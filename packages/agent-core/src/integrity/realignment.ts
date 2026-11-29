/**
 * Row Realignment Engine — column-shift defense.
 *
 * Given a row and per-column value profiles (built by AI #1), detect rows
 * where values landed in the wrong columns due to source-data column shifts
 * (extra commas in CSV, mis-aligned Excel cells, swapped fields in API
 * payloads, etc.) and propose a realignment.
 *
 * Algorithm (deterministic, no AI call at runtime):
 *   1. Score the original row against profiles
 *   2. If alignment score ≥ threshold → row is clean, pass through, unless what the profiles' samples showed finds a shift or
 *      a swap the score cannot see (sampledShift: values moved into neighbouring columns of the same type)
 *   3. Otherwise try shift candidates (−3..+3 positions)
 *   4. For each shift, build hypothetical realigned row and score it
 *   5. If the best shift score clearly dominates the original → auto-realign
 *   6. Otherwise → quarantine with diagnostic info
 *
 * A repaired row never holds a value the source row did not hold in that place or a neighbouring one: a cell a shift has
 * no value for (the field a row is missing, a value pushed past the last column) is left empty (2026-11-29).
 *
 * Transport-agnostic: works on Record<string, unknown> rows, so the same
 * engine plugs into local-file sync, NangoDriver pass-through, agent
 * passthrough, and any other entry point.
 *
 * Design principle: AI builds the rules once (column profiles via AI #1);
 * deterministic code applies them at scale. Matches the AI #4 self-healing
 * pattern already in production.
 */
import {
  classifyForScoring,
  sampledFit,
  scoreClassifiedAgainstProfile,
  scoreValueAgainstProfile,
  type ClassifiedValue,
  type SampledFit,
  type ValueProfile,
} from './value-profile';

/** Scores one value against one profile: scoreValueAgainstProfile, or a scorer for one row that gives the same scores. */
type ValueScorer = (value: unknown, profile: ValueProfile) => number;

/**
 * A scorer for ONE row (2026-11-26): each distinct value of the row is classified once (classifyForScoring), and every score
 * is scoreClassifiedAgainstProfile of that classification, which is what scoreValueAgainstProfile computes, so every score is
 * the same. A row the realigner searches has its values scored against up to 30 arrangements; classifying each value every
 * time was the realigner's main cost. Keyed by the value itself: a row holds few, and a Map of them is cheaper than the
 * classification it saves (a cache across rows, keyed by text, cost as much as it saved, measured on the 200,000-row file).
 */
function rowValueScorer(): ValueScorer {
  return rowReader().score;
}

/** One row's scorer ({@link rowValueScorer}) and, from the same classifications, each value's {@link SampledFit}. */
interface RowReader {
  score: ValueScorer;
  fit: (value: unknown, profile: ValueProfile) => SampledFit;
  classify: (value: unknown) => ClassifiedValue | null;
}
function rowReader(): RowReader {
  const memo = new Map<unknown, ClassifiedValue | null>();
  const classify = (value: unknown): ClassifiedValue | null => {
    let classified = memo.get(value);
    if (classified === undefined) {
      classified = classifyForScoring(value);
      memo.set(value, classified);
    }
    return classified;
  };
  return {
    score: (value, profile) => scoreClassifiedAgainstProfile(value, classify(value), profile),
    fit: (value, profile) => {
      const classified = classify(value);
      return sampledFit(value, classified, profile, scoreClassifiedAgainstProfile(value, classified, profile));
    },
    classify,
  };
}

// ─────────────────────────────────────────────────────────────────────────────
// Types
// ─────────────────────────────────────────────────────────────────────────────

export interface AlignmentCheckInput {
  /** The row to check (keys = source column names) */
  row: Record<string, unknown>;
  /** Source columns in their positional order (matches the source header order) */
  columnOrder: string[];
  /** Value profile per source column (keyed by source column name). Columns without profiles are skipped. */
  profiles: Record<string, ValueProfile | undefined>;
}

export interface AlignmentDiagnostic {
  column: string;
  value: unknown;
  score: number;
  reason: string;
}

/**
 * Describes how a realigned row was transformed from the original.
 *
 * Pivot-shift: the value at `pivot` and beyond moved by `shift` positions.
 * Swaps: pairs of columns whose values were transposed. Swaps catch same-type
 * column-shift bugs that pivot-shifts can't (two free-text columns swapped,
 * shared-enum columns transposed, etc.) by routing each value to the column
 * whose profile it actually fits — the cross-column referential-integrity
 * extension to the basic shift search.
 */
export interface AlignmentTransformation {
  /** Shift offset applied at the pivot (0 = no shift) */
  shift: number;
  /** 0-based column index from which the shift applies (0 = whole-row shift) */
  pivot: number;
  /** Column-name pairs whose values were swapped. Empty when no swaps applied. */
  swaps: Array<[string, string]>;
}

export type AlignmentVerdict =
  /** Row matches its profile — no action needed */
  | { kind: 'aligned'; score: number }
  /** Row had issues but a clear transformation fixes them — engine returns the realigned row */
  | {
      kind: 'realigned';
      /** Back-compat: equal to transformation.shift */
      shift: number;
      /** Back-compat: equal to transformation.pivot */
      pivot: number;
      /** Full description of what changed (shift + any swaps) */
      transformation: AlignmentTransformation;
      originalScore: number;
      newScore: number;
      realigned: Record<string, unknown>;
      diagnostics: AlignmentDiagnostic[];
    }
  /** Row has issues and no transformation clearly fixes them — quarantine */
  | {
      kind: 'quarantine';
      originalScore: number;
      diagnostics: AlignmentDiagnostic[];
      bestAttempt?: { shift: number; pivot: number; swaps: Array<[string, string]>; score: number };
    };

export interface RealignmentOptions {
  /** Minimum per-row alignment score to consider the row "clean" (default 0.65) */
  alignedThreshold?: number;
  /** Minimum improvement (new_score - original_score) to apply a shift (default 0.20) */
  improvementThreshold?: number;
  /** Minimum new_score required to apply a shift (default 0.70) */
  applyThreshold?: number;
  /** How many positions to try shifting (default 3 in each direction) */
  maxShift?: number;
  /** Enable cross-column swap search (default true). Disable to skip the O(K²) swap pass. */
  enableSwapSearch?: boolean;
  /** Max number of low-scoring columns to consider for pairwise swaps (default 6 — bounds the K² blowup) */
  maxSwapCandidates?: number;
}

const DEFAULT_OPTIONS: Required<RealignmentOptions> = {
  alignedThreshold: 0.65,
  improvementThreshold: 0.20,
  applyThreshold: 0.70,
  maxShift: 3,
  enableSwapSearch: true,
  maxSwapCandidates: 6,
};

// ─────────────────────────────────────────────────────────────────────────────
// Core scoring
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Score how well a row's values match their column profiles.
 *
 * Returns the average per-column score across columns that have a profile.
 * Columns without a profile contribute a neutral 0.5 (no signal).
 * Returns per-column diagnostics for any column that scored below 0.3.
 * `cells`, when given, receives each profiled cell's score at the cell's place in columnOrder.
 */
function scoreRow(
  row: Record<string, unknown>,
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  score: ValueScorer = scoreValueAgainstProfile,
  cells?: Float64Array
): { score: number; problems: AlignmentDiagnostic[] } {
  if (columnOrder.length === 0) return { score: 1, problems: [] };

  let total = 0;
  let scored = 0;
  const problems: AlignmentDiagnostic[] = [];

  for (let i = 0; i < columnOrder.length; i++) {
    const col = columnOrder[i];
    const profile = profiles[col];
    if (!profile) continue; // no signal for this column
    const value = row[col];
    const cellScore = score(value, profile);
    if (cells) cells[i] = cellScore;
    total += cellScore;
    scored++;
    if (cellScore < 0.3) {
      problems.push({
        column: col,
        value,
        score: cellScore,
        reason: describeMismatch(value, profile),
      });
    }
  }

  if (scored === 0) return { score: 0.5, problems: [] };
  return { score: total / scored, problems };
}

/**
 * The positions in `columnOrder` whose column has a profile, in order: the only positions a row's score reads. Kept per
 * (columnOrder, profiles) pair, which a batch passes unchanged for every row.
 */
const profiledPositionsCache = new WeakMap<string[], WeakMap<object, number[] | null>>();
/** Null when a column name repeats: a built row then holds one value per name, and only building it scores it the same. */
function profiledPositions(columnOrder: string[], profiles: Record<string, ValueProfile | undefined>): number[] | null {
  let byProfiles = profiledPositionsCache.get(columnOrder);
  if (!byProfiles) { byProfiles = new WeakMap(); profiledPositionsCache.set(columnOrder, byProfiles); }
  let out = byProfiles.get(profiles);
  if (out === undefined) {
    if (new Set(columnOrder).size !== columnOrder.length) {
      out = null;
    } else {
      out = [];
      for (let i = 0; i < columnOrder.length; i++) if (profiles[columnOrder[i]]) out.push(i);
    }
    byProfiles.set(profiles, out);
  }
  return out;
}

/**
 * THE SCORE OF A SHIFTED ROW, WITHOUT BUILDING IT (2026-11-26). Exactly `scoreRow(buildShiftedRow(row, columnOrder, shift,
 * pivot), columnOrder, profiles).score`: the same values scored against the same profiles, added in the same order (the
 * profiled positions in column order), so the same number to the last bit. The shift search scored up to 30 candidates per
 * row that did not fit its profiles, each a new object of every column: on prod's 200,000-row sales file, 54,892 such rows
 * held Cube's one event loop for 20.4 s (landmine "Realigning a 200,000-row agent read holds Cube's process").
 *
 * `beat` (the best score so far): scoring stops once the cells left, each scoring at most 1, cannot bring the candidate above
 * it, and a number below `beat` is returned. The search keeps a candidate only when its score is above `beat`, so it keeps
 * the same one. The margin (1e-9) is far above the rounding of a sum of a row's cell scores, so a candidate that would score
 * above `beat` is always scored to the end, in the same order, to the same number.
 */
function scoreShiftedRow(
  row: Record<string, unknown>,
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  shift: number,
  pivot: number,
  score: ValueScorer = scoreValueAgainstProfile,
  beat: number = -Infinity
): number {
  if (columnOrder.length === 0) return 1;
  const positions = profiledPositions(columnOrder, profiles);
  if (positions === null) return scoreRow(buildShiftedRow(row, columnOrder, shift, pivot), columnOrder, profiles, score).score;
  if (positions.length === 0) return 0.5;
  const m = positions.length;
  const stopBelow = beat === -Infinity ? -Infinity : (beat - 1e-9) * m;
  let total = 0;
  for (let k = 0; k < m; k++) {
    const i = positions[k];
    let value: unknown;
    if (i < pivot) {
      value = row[columnOrder[i]];
    } else if (i + shift < pivot) {
      value = null; // a cell the shift has no value for: see buildShiftedRow
    } else {
      const sourceCol = columnOrder[i + shift];
      value = sourceCol !== undefined ? row[sourceCol] : null;
    }
    total += score(value, profiles[columnOrder[i]] as ValueProfile);
    if (total + (m - k - 1) < stopBelow) return total / m;
  }
  return total / m;
}

/**
 * Whether a shift puts at least one moved value in a column with a profile (2026-11-29). A shift that only empties cells, or
 * moves values only into columns no profile reads, shows nothing about where its values belong; once an empty cell could
 * score better than the misplaced value it replaced, such a shift won, and the value was lost.
 */
function placesAJudgedValue(positions: number[], width: number, shift: number, pivot: number): boolean {
  for (const i of positions) {
    if (i < pivot) continue;
    const j = i + shift;
    if (j >= pivot && j < width) return true;
  }
  return false;
}

/** Scores this close are the same score: a row's cell scores added in another order differ by rounding alone. */
const SCORE_TIE = 1e-9;

/**
 * How many of an arrangement's profiled cells read as a 'miss' or as 'unusual' against their samples ({@link sampledFit});
 * the cells the arrangement empties are not counted.
 */
function sampledTally(
  row: Record<string, unknown>,
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  reader: RowReader,
  shift: number,
  pivot: number
): { strong: number; unusual: number } {
  let strong = 0;
  let unusual = 0;
  for (let i = 0; i < columnOrder.length; i++) {
    const col = columnOrder[i];
    const profile = profiles[col];
    if (!profile) continue;
    let value: unknown;
    if (i < pivot) {
      value = row[col];
    } else {
      const j = i + shift;
      if (j < pivot || j >= columnOrder.length) continue;
      value = row[columnOrder[j]];
    }
    const fit = reader.fit(value, profile);
    if (fit === 'miss') strong++;
    else if (fit === 'unusual') unusual++;
  }
  return { strong, unusual };
}

function describeMismatch(value: unknown, profile: ValueProfile): string {
  if (value === null || value === undefined || value === '') {
    return `null/empty value in column with nullRate=${profile.nullRate.toFixed(2)}`;
  }
  const reasons: string[] = [];
  if (profile.enumValues && profile.enumValues.length > 0) {
    const inEnum = profile.enumValues.includes(String(value).trim());
    if (!inEnum) {
      reasons.push(`value "${String(value).slice(0, 60)}" not in enum [${profile.enumValues.slice(0, 5).join(', ')}${profile.enumValues.length > 5 ? ', …' : ''}]`);
    }
  }
  if (profile.patterns) {
    const expected = Object.keys(profile.patterns).filter((k) => k !== 'customRegex');
    if (expected.length > 0) reasons.push(`expected pattern: ${expected.join('|')}`);
  }
  if (reasons.length === 0) reasons.push(`type mismatch (profile primaryType=${profile.primaryType})`);
  return reasons.join('; ');
}

// ─────────────────────────────────────────────────────────────────────────────
// Shift generation
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Build a hypothetical realigned row by shifting positional column assignments
 * from a pivot point onward.
 *
 * Most real-world column-shift bugs (stray comma in a CSV, dropped cell in
 * Excel) cause a PARTIAL shift — columns before the pivot stay aligned,
 * columns from the pivot onward shift by a constant offset. Whole-row
 * shifts (pivot=0) are also handled.
 *
 * shift=+1 from pivot=P: for columns at positions ≥ P, each receives the
 *   value that was at the NEXT position (i.e., values shift LEFT to recover
 *   from an EXTRA empty field that pushed everything right).
 * shift=−1 from pivot=P: for columns at positions > P, each receives the
 *   value that was at the PREVIOUS position (i.e., values shift RIGHT to
 *   recover from a MISSING field that pulled everything left), and the
 *   column at P is left EMPTY: it is the missing field.
 *
 * Columns before the pivot keep their original values. A column the shift has
 * no value for is null: past the row's end, or (for shift=−k) the k columns
 * from the pivot. Until 2026-11-29 those k columns took the values of the k
 * columns before the pivot, so a repaired row held each of those values twice:
 * on 7 test files with seeded shifts, 561 such copies in 964 rows missing fields,
 * 164 of those rows repaired exactly (671 once empty).
 */
function buildShiftedRow(
  row: Record<string, unknown>,
  columnOrder: string[],
  shift: number,
  pivot: number = 0
): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (let i = 0; i < columnOrder.length; i++) {
    if (i < pivot) {
      // Before the pivot: keep original value
      result[columnOrder[i]] = row[columnOrder[i]];
      continue;
    }
    const sourceIdx = i + shift;
    if (sourceIdx < pivot) {
      result[columnOrder[i]] = null;
      continue;
    }
    const sourceCol = columnOrder[sourceIdx];
    result[columnOrder[i]] = sourceCol !== undefined ? row[sourceCol] : null;
  }
  return result;
}

/**
 * Apply a sequence of pairwise swaps to a row's column values.
 * Each swap = transpose the two named columns' values.
 */
function applySwaps(
  row: Record<string, unknown>,
  swaps: Array<[string, string]>
): Record<string, unknown> {
  if (swaps.length === 0) return row;
  const result = { ...row };
  for (const [a, b] of swaps) {
    const tmp = result[a];
    result[a] = result[b];
    result[b] = tmp;
  }
  return result;
}

/**
 * Cross-column referential-integrity search: find pairs of low-scoring
 * columns whose values would each fit BETTER if swapped.
 *
 * Catches the same-type column-shift class that pivot-shifts can't handle:
 *   - Two free-text columns transposed (Dr. Martin ↔ Project name)
 *   - Two shared-enum columns swapped (approval_status ↔ ship_status)
 *   - A code-like value in a name field and a name in a code field
 *
 * Algorithm:
 *   1. Find the K worst-scoring columns in the row (default K=6)
 *   2. For each pair (A, B) in that set, score the row with A and B swapped
 *   3. Return the best single-swap candidate; if its score beats the
 *      current best by `improvementThreshold`, apply it and recurse
 *      (greedy multi-swap up to maxIterations)
 *
 * Bounded: K=6 means at most 15 pair checks per iteration × 3 iterations = 45
 * score evaluations. Each score is O(N) deterministic comparisons. Still
 * microseconds per row at typical column counts.
 */
function searchSwaps(
  row: Record<string, unknown>,
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  startScore: number,
  startProblems: AlignmentDiagnostic[],
  maxSwapCandidates: number,
  improvementThreshold: number,
  score: ValueScorer = scoreValueAgainstProfile
): { score: number; swaps: Array<[string, string]>; row: Record<string, unknown> } | null {
  // Greedy multi-swap: apply best single swap if it improves, then look for another
  const MAX_ITERATIONS = 3;
  let currentRow = row;
  let currentScore = startScore;
  let currentProblems = startProblems;
  const appliedSwaps: Array<[string, string]> = [];

  for (let iter = 0; iter < MAX_ITERATIONS; iter++) {
    // Pick K lowest-scoring columns as swap candidates
    const candidates = currentProblems
      .slice()
      .sort((a, b) => a.score - b.score)
      .slice(0, maxSwapCandidates)
      .map((p) => p.column);

    if (candidates.length < 2) break;

    let bestPairScore = currentScore;
    let bestPair: [string, string] | null = null;
    let bestRow: Record<string, unknown> | null = null;

    for (let i = 0; i < candidates.length; i++) {
      for (let j = i + 1; j < candidates.length; j++) {
        const a = candidates[i];
        const b = candidates[j];
        const swapped = applySwaps(currentRow, [[a, b]]);
        const swappedScore = scoreRow(swapped, columnOrder, profiles, score).score;
        if (swappedScore > bestPairScore) {
          bestPairScore = swappedScore;
          bestPair = [a, b];
          bestRow = swapped;
        }
      }
    }

    // Stop when no swap improves materially
    if (!bestPair || !bestRow || bestPairScore - currentScore < improvementThreshold / 4) break;

    appliedSwaps.push(bestPair);
    currentRow = bestRow;
    currentScore = bestPairScore;
    // Recompute problems for next iteration
    const next = scoreRow(currentRow, columnOrder, profiles, score);
    currentProblems = next.problems;
  }

  if (appliedSwaps.length === 0) return null;
  return { score: currentScore, swaps: appliedSwaps, row: currentRow };
}

// ─────────────────────────────────────────────────────────────────────────────
// Public API
// ─────────────────────────────────────────────────────────────────────────────

/** How many of the cells an arrangement moves may still read as odd against their samples, for the check below to take it. */
const SAMPLED_SHIFT_MAX_LEFT = 1;

/**
 * A SHIFT THE SCORE CANNOT SEE (2026-11-29). A row whose values moved into neighbouring columns of the same type scores as
 * aligned. The size-test file's row missing one field after `region` put `SKU-10785` in the store-code column (0.7, a text
 * in a text column) and `294.68` in a quantity column sampled from 1 to 20 (0.9, inside 100 times the sampled span): the
 * row missing a field was called aligned and its totals took the moved values, where the same row with a field too many
 * was repaired (landmine "With profiles from 10 sample values, the realigner does not see a row shifted one column left").
 *
 * Such a row is read by what its columns' samples showed ({@link sampledFit}), and only when two or more of its profiled
 * cells read as odd, one of them a 'miss' (a value of another type, a fraction where every sample was whole, a value the
 * column's own pattern does not match). It is tried in the arrangements the search below tries (each shift at pivots
 * around every odd cell) and in the exchange of any two odd cells. An arrangement is taken only when it makes no cell read
 * worse, explains two odd cells or more (one a 'miss'), at least one of them by a value now in a column where it fits,
 * leaves at most SAMPLED_SHIFT_MAX_LEFT of the cells it moves odd, and gives no cell a clear mismatch. Of those, the one
 * that leaves fewest odd cells, explains most, fits most, empties fewest and changes fewest cells is taken.
 *
 * One value outside its sample (a big order, a new store, an early customer number) is never enough, and nothing is
 * quarantined here: a row this does not move stays aligned, as it was. Measured on 8 test files with seeded shifts, swaps,
 * blanks and placeholders, and profiles from 10 rows: no unperturbed row moved, and 42 test files read as they are, at 10
 * and 30 sample rows, gave no row this moved that the realigner did not move before.
 */
function sampledShift(
  row: Record<string, unknown>,
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  reader: RowReader,
  opts: Required<RealignmentOptions>,
  cells: Float64Array
): { shift: number; pivot: number; swaps: Array<[string, string]>; realigned: Record<string, unknown>; newScore: number; misses: AlignmentDiagnostic[] } | null {
  const positions = profiledPositions(columnOrder, profiles);
  if (positions === null || positions.length < 2) return null;
  const m = positions.length;
  // Most rows have no odd cell: they are read with the scores the scoring pass kept, and nothing is built for them.
  let odd = 0;
  let strongSeen = 0;
  for (let k = 0; k < m; k++) {
    const i = positions[k];
    const value = row[columnOrder[i]];
    const fit = sampledFit(value, reader.classify(value), profiles[columnOrder[i]] as ValueProfile, cells[i]);
    if (fit === 'miss') { odd++; strongSeen++; } else if (fit === 'unusual') odd++;
  }
  if (odd < 2 || strongSeen < 1) return null;

  const before: SampledFit[] = new Array(m);
  const oddCells: number[] = [];
  const pivots = new Set<number>([0]);
  for (let k = 0; k < m; k++) {
    const i = positions[k];
    const value = row[columnOrder[i]];
    before[k] = sampledFit(value, reader.classify(value), profiles[columnOrder[i]] as ValueProfile, cells[i]);
    if (before[k] === 'miss' || before[k] === 'unusual') {
      oddCells.push(k);
      // A shift starts at or just before a cell it moved; an earlier odd value may be one that is only unusual, so the
      // pivots tried are those around EVERY odd cell, not the first one only.
      for (let p = Math.max(0, i - 2); p <= Math.min(columnOrder.length - 1, i + 1); p++) pivots.add(p);
    }
  }

  type Arrangement = { shift: number; pivot: number; swap: [number, number] | null };
  type Reading = { strongLeft: number; left: number; explained: number; fits: number; vacated: number; changed: number };
  /** How an arrangement reads against the samples, or null when it is not taken (see the doc comment above). */
  const read = (a: Arrangement): Reading | null => {
    let strongLeft = 0;
    let left = 0;
    let leftMoved = 0;
    let explained = 0;
    let strongExplained = 0;
    let fixed = 0;
    let fits = 0;
    let vacated = 0;
    let total = 0;
    let n = 0;
    for (let k = 0; k < m; k++) {
      const i = positions[k];
      const col = columnOrder[i];
      const profile = profiles[col] as ValueProfile;
      const was = before[k];
      // A cell the arrangement moves a value into (a shift from its pivot on, or one of the two cells a swap exchanges).
      const moved = a.swap ? k === a.swap[0] || k === a.swap[1] : i >= a.pivot;
      let value: unknown;
      if (a.swap) {
        value = k === a.swap[0] ? row[columnOrder[positions[a.swap[1]]]] : k === a.swap[1] ? row[columnOrder[positions[a.swap[0]]]] : row[col];
      } else if (i < a.pivot) {
        value = row[col];
      } else {
        const j = i + a.shift;
        if (j < a.pivot || j >= columnOrder.length) {
          // A cell the arrangement has no value for: the field the row is missing, or a value pushed past the end.
          vacated++;
          if (was === 'miss' || was === 'unusual') { explained++; if (was === 'miss') strongExplained++; }
          continue;
        }
        value = row[columnOrder[j]];
      }
      const cell = reader.score(value, profile);
      if (cell < 0.2) return null;
      total += cell;
      n++;
      const now = reader.fit(value, profile);
      // No cell may read worse than it did: a fit stays a fit, an unusual value does not become a miss, and a value is not
      // traded for an empty cell.
      if ((now === 'miss' && was !== 'miss') || (now === 'unusual' && (was === 'fit' || was === 'open')) || (now === 'open' && was === 'fit')) {
        return null;
      }
      if (now === 'fit') {
        fits++;
        if (was === 'miss' || was === 'unusual') { fixed++; explained++; if (was === 'miss') strongExplained++; }
      } else if (now === 'miss') { left++; strongLeft++; if (moved) leftMoved++; }
      else if (now === 'unusual') { left++; if (moved) leftMoved++; }
    }
    // The cells the arrangement moves must read as fits but for SAMPLED_SHIFT_MAX_LEFT; an odd cell it leaves where it was
    // says nothing about it (the size-test file's first 1,000 transaction numbers all sit below the sampled range).
    if (fixed < 1 || explained < 2 || strongExplained < 1 || leftMoved > SAMPLED_SHIFT_MAX_LEFT) return null;
    if (n === 0 || total / n < opts.alignedThreshold) return null;
    return { strongLeft, left, explained, fits, vacated, changed: a.swap ? 2 : columnOrder.length - a.pivot };
  };
  const beats = (t: Reading, b: Reading): boolean =>
    t.strongLeft !== b.strongLeft ? t.strongLeft < b.strongLeft
      : t.left !== b.left ? t.left < b.left
        : t.explained !== b.explained ? t.explained > b.explained
          : t.fits !== b.fits ? t.fits > b.fits
            : t.vacated !== b.vacated ? t.vacated < b.vacated
              : t.changed < b.changed;

  const top: { arrangement: Arrangement | null; reading: Reading | null } = { arrangement: null, reading: null };
  const consider = (a: Arrangement) => {
    const reading = read(a);
    if (reading && (!top.reading || beats(reading, top.reading))) { top.arrangement = a; top.reading = reading; }
  };
  for (const pivot of pivots) {
    for (let s = 1; s <= opts.maxShift; s++) {
      for (const shift of [-s, s]) consider({ shift, pivot, swap: null });
    }
  }
  // Two odd cells exchanged: a swap is explained by changing those two alone.
  for (let x = 0; x < oddCells.length; x++) {
    for (let y = x + 1; y < oddCells.length; y++) consider({ shift: 0, pivot: 0, swap: [oddCells[x], oddCells[y]] });
  }
  const chosen = top.arrangement;
  if (!chosen) return null;

  let realigned: Record<string, unknown>;
  let swaps: Array<[string, string]> = [];
  if (chosen.swap) {
    swaps = [[columnOrder[positions[chosen.swap[0]]], columnOrder[positions[chosen.swap[1]]]]];
    realigned = applySwaps(row, swaps);
  } else {
    realigned = buildShiftedRow(row, columnOrder, chosen.shift, chosen.pivot);
  }
  const misses: AlignmentDiagnostic[] = oddCells.map((k) => {
    const col = columnOrder[positions[k]];
    const profile = profiles[col] as ValueProfile;
    return { column: col, value: row[col], score: reader.score(row[col], profile), reason: describeSampledMiss(row[col], profile) };
  });
  return {
    shift: chosen.shift,
    pivot: chosen.pivot,
    swaps,
    realigned,
    newScore: scoreRow(realigned, columnOrder, profiles, reader.score).score,
    misses,
  };
}

/** Why a value is odd against its column's samples, in words for the diagnostics. */
function describeSampledMiss(value: unknown, profile: ValueProfile): string {
  if (value === null || value === undefined || (typeof value === 'string' && value.trim() === '')) {
    return 'empty, in a column its samples always filled';
  }
  const text = String(value).slice(0, 60);
  const n = typeof value === 'number' ? value : Number(String(value).trim());
  if (profile.numericRange && Number.isFinite(n) && String(value).trim() !== '') {
    const { min, max } = profile.numericRange;
    if (profile.primaryType === 'integer' && !Number.isInteger(n)) return `${text} is not a whole number, where every sample was`;
    if (n < min || n > max) return `${text} is outside the sampled range ${min} to ${max}`;
  }
  if (profile.patterns?.customRegex) return `"${text}" does not match the column's pattern ${profile.patterns.customRegex}`;
  if (profile.lengthRange) return `"${text}" is ${text.length} characters, where the samples were ${profile.lengthRange.min} to ${profile.lengthRange.max}`;
  return describeMismatch(value, profile);
}

/** The row being checked: each profiled cell's score, by its place in columnOrder. One buffer, reused row after row. */
let cellBuffer = new Float64Array(64);

/**
 * Check a row's alignment against column profiles and propose a fix if needed.
 *
 * Single-row entry point. For bulk processing, use {@link realignRows}.
 */
export function checkRowAlignment(
  input: AlignmentCheckInput,
  options: RealignmentOptions = {}
): AlignmentVerdict {
  const opts = { ...DEFAULT_OPTIONS, ...options };
  const { row, columnOrder, profiles } = input;

  // One scorer for this row: each of its values is classified once (rowReader), for every score below.
  const reader = rowReader();
  const score = reader.score;

  // 1. Score the original row (each cell's score kept, for the check of a row that scores as aligned)
  if (cellBuffer.length < columnOrder.length) cellBuffer = new Float64Array(columnOrder.length * 2);
  const original = scoreRow(row, columnOrder, profiles, score, cellBuffer);

  // Aligned check uses BOTH a healthy mean score AND a critical-column floor.
  // Without the floor, a row with a few profile-broken cells gets drowned out
  // by many healthy cells and the mean creeps above the threshold — but those
  // broken cells are exactly the same-type-swap or single-cell-misplacement
  // signals we need the swap search to handle. A row is only "aligned" when:
  //   • mean score ≥ alignedThreshold (overall row health)
  //   • AND no column scores below 0.2 (no critically broken cell)
  // The 0.2 floor matches the threshold at which scoreValueAgainstProfile
  // returns a "clear mismatch" — typically enum violation or wrong type.
  const hasCriticallyBrokenColumn = original.problems.some((p) => p.score < 0.2);
  if (original.score >= opts.alignedThreshold && !hasCriticallyBrokenColumn) {
    // The score cannot see values that moved into neighbouring columns of the same type; the samples can (sampledShift).
    const moved = sampledShift(row, columnOrder, profiles, reader, opts, cellBuffer);
    if (moved) {
      return {
        kind: 'realigned',
        shift: moved.shift,
        pivot: moved.pivot,
        transformation: { shift: moved.shift, pivot: moved.pivot, swaps: moved.swaps },
        originalScore: original.score,
        newScore: moved.newScore,
        realigned: moved.realigned,
        diagnostics: moved.misses,
      };
    }
    return { kind: 'aligned', score: original.score };
  }

  // 2. Try shift candidates × pivot points. Most real-world column-shift
  // bugs are PARTIAL: a stray comma in a CSV shifts only the columns after
  // it. Whole-row shifts (pivot=0) are a special case and also tried.
  //
  // Pivot selection: use the FIRST problematic column as the most likely
  // pivot, plus a few neighbors and pivot=0 for completeness. Scanning all
  // N pivots is wasteful when we already know where the misalignment starts.
  const candidatePivots = new Set<number>([0]);
  if (original.problems.length > 0) {
    const firstBadCol = original.problems[0].column;
    const firstBadIdx = columnOrder.indexOf(firstBadCol);
    if (firstBadIdx >= 0) {
      for (let p = Math.max(0, firstBadIdx - 2); p <= Math.min(columnOrder.length - 1, firstBadIdx + 1); p++) {
        candidatePivots.add(p);
      }
    }
  }

  let bestShift = 0;
  let bestPivot = 0;
  let bestScore = original.score;
  let bestRow: Record<string, unknown> | null = null;
  let bestSwaps: Array<[string, string]> = [];
  let bestTally: { strong: number; unusual: number } | null = null;
  // The best score any shift reached. Whether a row is moved is decided by it; which of two shifts within `near` of each
  // other is taken is decided by the samples (below).
  let reached = original.score;

  // Each candidate is scored without being built (scoreShiftedRow); only the winner is built, after the search. A shift is
  // never 0 here, so a winner always has bestShift !== 0, and the row built from it is the candidate that won.
  const judged = profiledPositions(columnOrder, profiles);
  // Half of one cell's score, as a share of the row's: what trading an empty cell for a misplaced value can change.
  const near = judged !== null && judged.length > 0 ? 0.5 / judged.length : SCORE_TIE;
  for (const pivot of candidatePivots) {
    for (let s = 1; s <= opts.maxShift; s++) {
      for (const shift of [-s, s]) {
        if (judged !== null && !placesAJudgedValue(judged, columnOrder.length, shift, pivot)) continue;
        // Once a shift is the best so far, one within `near` of it is scored to the end (see scoreShiftedRow's `beat`).
        const shiftedScore = scoreShiftedRow(row, columnOrder, profiles, shift, pivot, score, bestShift !== 0 ? bestScore - near : bestScore);
        if (shiftedScore > reached) reached = shiftedScore;
        if (bestShift === 0) {
          if (shiftedScore > bestScore + SCORE_TIE) {
            bestScore = shiftedScore;
            bestShift = shift;
            bestPivot = pivot;
            bestSwaps = [];
            bestTally = null;
          }
          continue;
        }
        if (shiftedScore > bestScore + near + SCORE_TIE) {
          bestScore = shiftedScore;
          bestShift = shift;
          bestPivot = pivot;
          bestSwaps = [];
          bestTally = null;
          continue;
        }
        if (shiftedScore < bestScore - near - SCORE_TIE) continue;
        // Two shifts the score cannot tell apart by more than half a cell (2026-11-29). An empty cell scores as an empty cell
        // wherever it is, and lower than a misplaced value of the right type, so a row missing a field scores about the same
        // repaired at its own place or a column off. The samples decide, then the score, then the shift that empties or
        // drops the right cell.
        const mine = sampledTally(row, columnOrder, profiles, reader, shift, pivot);
        const theirs: { strong: number; unusual: number } = bestTally ?? sampledTally(row, columnOrder, profiles, reader, bestShift, bestPivot);
        bestTally = theirs;
        const wins = mine.strong !== theirs.strong ? mine.strong < theirs.strong
          : mine.unusual !== theirs.unusual ? mine.unusual < theirs.unusual
            : Math.abs(shiftedScore - bestScore) > SCORE_TIE ? shiftedScore > bestScore
              : Math.sign(shift) !== Math.sign(bestShift) || pivot === bestPivot ? Math.abs(shift) < Math.abs(bestShift)
                // A missing field empties the cell at the pivot: the later pivot empties the cell that held the moved value,
                // not a cell before it. An extra field drops the value at the pivot: the earlier pivot drops the extra
                // value, not a true one after it.
                : shift < 0 ? pivot > bestPivot : pivot < bestPivot;
        if (wins) {
          bestScore = shiftedScore;
          bestShift = shift;
          bestPivot = pivot;
          bestSwaps = [];
          bestTally = mine;
        }
      }
    }
  }
  if (bestShift !== 0) bestRow = buildShiftedRow(row, columnOrder, bestShift, bestPivot);

  // 2b. Cross-column swap search (referential integrity extension).
  // Closes the same-type column-shift gap that pivot-shifts can't catch:
  // when two columns of compatible types had their values transposed,
  // shifting won't help — only swapping the values does. Runs against
  // the BEST candidate so far (post-shift if a shift won) so swaps can
  // stack on top of a partial shift fix.
  if (opts.enableSwapSearch) {
    const swapBaseRow = bestRow || row;
    const swapBaseScore = bestScore;
    const swapBaseProblems = scoreRow(swapBaseRow, columnOrder, profiles, score).problems;
    const swapResult = searchSwaps(
      swapBaseRow,
      columnOrder,
      profiles,
      swapBaseScore,
      swapBaseProblems,
      opts.maxSwapCandidates,
      opts.improvementThreshold,
      score
    );
    if (swapResult && swapResult.score > bestScore) {
      bestScore = swapResult.score;
      bestRow = swapResult.row;
      bestSwaps = swapResult.swaps;
    }
  }
  if (bestScore > reached) reached = bestScore;

  // 3. Decide whether to auto-realign or quarantine, by the best score reached: the shift the samples chose is within
  // half a cell of it.
  const improvement = reached - original.score;
  const hasTransformation = bestShift !== 0 || bestSwaps.length > 0;

  // A transformation that specifically fixes ALL critically-broken columns
  // is high-confidence even when the absolute improvement is small — the
  // alternative interpretation (false-positive realignment) doesn't fit
  // the evidence. Allow these through with a softer improvement floor.
  let criticalsFixed = false;
  if (hasTransformation && bestRow && hasCriticallyBrokenColumn) {
    const postProblems = scoreRow(bestRow, columnOrder, profiles, score).problems;
    const stillBroken = postProblems.some((p) => p.score < 0.2);
    criticalsFixed = !stillBroken;
  }
  const meetsImprovement =
    improvement >= opts.improvementThreshold || (criticalsFixed && improvement >= 0.05);

  if (hasTransformation && reached >= opts.applyThreshold && meetsImprovement) {
    const realigned = bestRow || buildShiftedRow(row, columnOrder, bestShift, bestPivot);
    return {
      kind: 'realigned',
      shift: bestShift,
      pivot: bestPivot,
      transformation: { shift: bestShift, pivot: bestPivot, swaps: bestSwaps },
      originalScore: original.score,
      newScore: bestScore,
      realigned,
      diagnostics: original.problems,
    };
  }

  return {
    kind: 'quarantine',
    originalScore: original.score,
    diagnostics: original.problems,
    bestAttempt: hasTransformation
      ? { shift: bestShift, pivot: bestPivot, swaps: bestSwaps, score: bestScore }
      : undefined,
  };
}

export interface RealignBatchSummary {
  total: number;
  aligned: number;
  realigned: number;
  quarantined: number;
  /**
   * Quarantined rows with POSITIVE misalignment evidence: a different column
   * arrangement (shift/swap) scored materially better than the original but
   * wasn't confident enough to auto-apply. This is the signal for a REAL
   * column-shift — distinct from rows that merely couldn't be verified (e.g.
   * incomplete value-profile enums penalizing valid out-of-sample values, where
   * NO rearrangement fits better and the data is almost certainly in the right
   * columns). Consumers should warn "possibly misaligned" on suspectedShift, NOT
   * on raw quarantined (which over-fires on numeric-heavy / sparse-profile data).
   */
  suspectedShift: number;
  /** Breakdown of how many realignments used each transformation kind */
  realignedByKind: { shiftOnly: number; swapOnly: number; shiftPlusSwap: number };
  realignmentExamples: Array<{
    rowIdx: number;
    shift: number;
    pivot: number;
    swaps: Array<[string, string]>;
    before: number;
    after: number;
  }>;
  quarantineExamples: Array<{ rowIdx: number; score: number; problems: AlignmentDiagnostic[] }>;
}

export interface RealignBatchOptions extends RealignmentOptions {
  /**
   * What to do with quarantined rows in the output:
   *   - 'drop': remove from output (default for sync — keeps DB clean)
   *   - 'keep': leave as-is in output (safe default for pass-through)
   *   - 'mark': add `__quarantine_reason` key (useful when caller wants to surface)
   */
  quarantineMode?: 'drop' | 'keep' | 'mark';
  /** Cap examples returned in summary (default 5) */
  exampleCap?: number;
}

interface BatchRun {
  out: Record<string, unknown>[];
  summary: RealignBatchSummary;
  mode: 'drop' | 'keep' | 'mark';
  cap: number;
  improvementFloor: number;
}

/** The result for a batch nothing can be compared against (no profile, or no row), or the state of a batch to tally. */
function startBatch(
  rows: Record<string, unknown>[],
  profiles: Record<string, ValueProfile | undefined>,
  options: RealignBatchOptions
): { done: { rows: Record<string, unknown>[]; summary: RealignBatchSummary } } | { run: BatchRun } {
  const mode = options.quarantineMode ?? 'keep';
  const cap = options.exampleCap ?? 5;

  // Skip work entirely if we have no profiles to compare against
  const profileCount = Object.values(profiles).filter((p) => p != null).length;
  if (profileCount === 0 || rows.length === 0) {
    return {
      done: {
        rows,
        summary: {
          total: rows.length,
          aligned: rows.length,
          realigned: 0,
          quarantined: 0,
          suspectedShift: 0,
          realignedByKind: { shiftOnly: 0, swapOnly: 0, shiftPlusSwap: 0 },
          realignmentExamples: [],
          quarantineExamples: [],
        },
      },
    };
  }

  // Effective improvement floor for counting a quarantined row as a suspected
  // shift (a materially-better arrangement existed). Matches the auto-apply
  // improvement gate so "suspected" means the same magnitude of evidence,
  // minus only the absolute-score confidence the auto-apply also requires.
  const improvementFloor = options.improvementThreshold ?? DEFAULT_OPTIONS.improvementThreshold;

  return {
    run: {
      out: [],
      summary: {
        total: rows.length,
        aligned: 0,
        realigned: 0,
        quarantined: 0,
        suspectedShift: 0,
        realignedByKind: { shiftOnly: 0, swapOnly: 0, shiftPlusSwap: 0 },
        realignmentExamples: [],
        quarantineExamples: [],
      },
      mode,
      cap,
      improvementFloor,
    },
  };
}

/** One row of a batch: its verdict counted, and the row (as it is, realigned, or marked) added to the output. */
function tallyRow(run: BatchRun, row: Record<string, unknown>, i: number, verdict: AlignmentVerdict): void {
  const { summary, out, mode, cap, improvementFloor } = run;
  if (verdict.kind === 'aligned') {
    summary.aligned++;
    out.push(row);
  } else if (verdict.kind === 'realigned') {
    summary.realigned++;
    const hasShift = verdict.transformation.shift !== 0;
    const hasSwap = verdict.transformation.swaps.length > 0;
    if (hasShift && hasSwap) summary.realignedByKind.shiftPlusSwap++;
    else if (hasSwap) summary.realignedByKind.swapOnly++;
    else summary.realignedByKind.shiftOnly++;
    if (summary.realignmentExamples.length < cap) {
      summary.realignmentExamples.push({
        rowIdx: i,
        shift: verdict.shift,
        pivot: verdict.pivot,
        swaps: verdict.transformation.swaps,
        before: verdict.originalScore,
        after: verdict.newScore,
      });
    }
    out.push(verdict.realigned);
  } else {
    // quarantine
    summary.quarantined++;
    // Count POSITIVE shift evidence: a candidate arrangement scored materially
    // better than the original. Absence of a better arrangement → the row
    // failed its profile but isn't shifted (incomplete enum / unverifiable
    // numeric) → NOT a suspected shift.
    if (
      verdict.kind === 'quarantine' &&
      verdict.bestAttempt &&
      verdict.bestAttempt.score - verdict.originalScore >= improvementFloor
    ) {
      summary.suspectedShift++;
    }
    if (summary.quarantineExamples.length < cap) {
      summary.quarantineExamples.push({
        rowIdx: i,
        score: verdict.originalScore,
        problems: verdict.diagnostics.slice(0, 5),
      });
    }
    if (mode === 'keep') {
      out.push(row);
    } else if (mode === 'mark') {
      out.push({
        ...row,
        __quarantine_reason: verdict.diagnostics
          .slice(0, 3)
          .map((d) => `${d.column}: ${d.reason}`)
          .join(' | '),
      });
    }
    // 'drop' → don't push
  }
}

/**
 * Apply realignment across a batch of rows.
 *
 * Returns the (possibly modified) row set plus a summary suitable for logging.
 * No throws — safe to call on any row set; rows without profiles are passed
 * through unchanged.
 *
 * Synchronous: a server answering other requests in the same process calls {@link realignRowsAsync}, which gives the
 * same result and lets the event loop run between slices.
 */
export function realignRows(
  rows: Record<string, unknown>[],
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  options: RealignBatchOptions = {}
): { rows: Record<string, unknown>[]; summary: RealignBatchSummary } {
  const started = startBatch(rows, profiles, options);
  if ('done' in started) return started.done;
  const { run } = started;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    tallyRow(run, row, i, checkRowAlignment({ row, columnOrder, profiles }, options));
  }
  return { rows: run.out, summary: run.summary };
}

// ─────────────────────────────────────────────────────────────────────────────
// The same, in slices (2026-11-26)
// ─────────────────────────────────────────────────────────────────────────────

/**
 * The longest the realigner runs before it lets the event loop go (ms). Cube answers every workspace on ONE event loop, and
 * realigning prod's 200,000-row sales file held it for 20.4 s: access checks queued behind it timed out ("Unable to verify
 * subscription status") and a read the web app was waiting on failed (landmine "Realigning a 200,000-row agent read holds
 * Cube's process"). Sliced, the work takes as long, and nothing waits behind it for more than a slice.
 */
export const REALIGN_SLICE_MS = 16;

const nowMs = (): number => (typeof performance !== 'undefined' && typeof performance.now === 'function' ? performance.now() : Date.now());
/** One turn of the event loop: setImmediate where there is one (Node), a timer of 0 elsewhere. */
const yieldToEventLoop: () => Promise<void> = typeof setImmediate === 'function'
  ? () => new Promise<void>((resolve) => { setImmediate(resolve); })
  : () => new Promise<void>((resolve) => { setTimeout(resolve, 0); });

/** Checks the clock every 64 rows, and lets the event loop go once a slice has run its length. */
function slicer(sliceMs: number): () => Promise<void> | null {
  let last = nowMs();
  let n = 0;
  return () => {
    if ((++n & 63) !== 0) return null;
    if (nowMs() - last < sliceMs) return null;
    return yieldToEventLoop().then(() => { last = nowMs(); });
  };
}

/**
 * {@link realignRows}, letting the event loop run every `sliceMs` (default {@link REALIGN_SLICE_MS}). The same verdicts in the
 * same order, so the same rows and summary.
 */
export async function realignRowsAsync(
  rows: Record<string, unknown>[],
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  options: RealignBatchOptions = {},
  sliceMs: number = REALIGN_SLICE_MS
): Promise<{ rows: Record<string, unknown>[]; summary: RealignBatchSummary }> {
  const started = startBatch(rows, profiles, options);
  if ('done' in started) return started.done;
  const { run } = started;
  const due = slicer(sliceMs);
  for (let i = 0; i < rows.length; i++) {
    const pause = due();
    if (pause) await pause;
    const row = rows[i];
    tallyRow(run, row, i, checkRowAlignment({ row, columnOrder, profiles }, options));
  }
  return { rows: run.out, summary: run.summary };
}

/**
 * The places of the rows that do not fit their columns (checkRowAlignment's verdict is not `aligned`), in order, letting the
 * event loop run every `sliceMs`: the scan a read that fetched only some columns gets in place of a realignment.
 */
export async function misfitRowPositionsAsync(
  rows: Record<string, unknown>[],
  columnOrder: string[],
  profiles: Record<string, ValueProfile | undefined>,
  options: RealignmentOptions = {},
  sliceMs: number = REALIGN_SLICE_MS
): Promise<number[]> {
  const out: number[] = [];
  const due = slicer(sliceMs);
  for (let i = 0; i < rows.length; i++) {
    const pause = due();
    if (pause) await pause;
    const verdict = checkRowAlignment({ row: rows[i], columnOrder, profiles }, options);
    if (!verdict || verdict.kind !== 'aligned') out.push(i);
  }
  return out;
}
