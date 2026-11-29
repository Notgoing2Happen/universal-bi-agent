// Written by scripts/sync-integrity.mjs: do not edit by hand, run the script.
// Which platform files this copy of the realigner is, the platform commit that last changed them, and a hash of their
// text (scripts/realigner-closure.cjs: the paths sorted, each path then its text with line endings read as LF). The
// agent sends the hash with each verdict its realigner makes, so the platform can tell its own realigner's verdict from
// an older copy's.
export const VENDORED_REALIGNER = {
  platformCommit: '8846a660547f034874fbf8769bfa94d8b5ced8af',
  sourceHash: '826bc491b8fd0cde6128662ac5a846bc6d7178fc60a1cf83fc9397f50b4558ec',
  files: [
    'integrity/normalize-string.ts',
    'integrity/placeholder-values.ts',
    'integrity/realignment.ts',
    'integrity/value-profile.ts',
    'mapping/source-unit.ts',
  ],
} as const;
