/**
 * Placeholders a source writes where it has no value ("N/A", "TBD", "unknown").
 *
 * ONE LIST for the value profile's format detection (value-profile.ts) and the file sync's column types
 * (packages/connectors local-files/column-types.ts): a placeholder never decides a column's type, and in a typed column it
 * is stored as "no value", the meaning the cube's sentinel guard gives it at read (lib/emission-strategy-sql.ts).
 *
 * English/Western defaults. Novel placeholders in other languages ("sin datos", "unbekannt", "不明") are routed to the AI
 * fallback in detect-emission-strategy-ai.ts and cached; the list is intentionally narrow, not a substitute for AI.
 */
export const DEFAULT_PLACEHOLDER_VALUES: ReadonlySet<string> = new Set<string>([
  'unknown',
  'n/a',
  'na',
  'tbd',
  'tbc',
  '—',
  '-',
  '?',
  '??',
  'null',
  'none',
  'pending',
  'unspecified',
  'unset',
  'undefined',
  'not applicable',
  'not available',
  'no data',
  'no value',
]);

/** True when a text value, lowercased and trimmed, is one of the default placeholders. */
export function isPlaceholderValue(s: string): boolean {
  return DEFAULT_PLACEHOLDER_VALUES.has(s.toLowerCase().trim());
}
