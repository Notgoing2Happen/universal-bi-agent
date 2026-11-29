// Written by scripts/sync-integrity.mjs: do not edit by hand, run the script.
// Which platform files this copy of the realigner is, the platform commit that last changed them, and a hash of their
// text (scripts/realigner-closure.cjs: the paths sorted, each path then its text with line endings read as LF). The
// agent sends the hash with each verdict its realigner makes, so the platform can tell its own realigner's verdict from
// an older copy's.
export const VENDORED_REALIGNER = {
  platformCommit: '174ef7eeaee5813fa641769e6091e987ba3e55ee',
  sourceHash: '4dc38001ea7c18e48cff7ad0e93a91169cdeeb66a814e2902e7cf2658833707f',
  files: [
    'integrity/normalize-string.ts',
    'integrity/placeholder-values.ts',
    'integrity/realignment.ts',
    'integrity/value-profile.ts',
    'mapping/source-unit.ts',
  ],
} as const;
