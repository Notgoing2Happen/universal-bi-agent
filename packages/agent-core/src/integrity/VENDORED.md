# Vendored integrity module — DO NOT hand-edit

These files are a **verbatim copy** of the platform realigner from
`Universal Intelligence/packages/ai/src/`, taken at platform commit **174ef7ee**.
`vendored-stamp.ts` names the exact files, the full commit and a hash of their text; the script writes it.

## Why vendored (not an npm dep)
The agent (`universal-bi-agent`) is a separate repo with no dependency on
`@universal-bi/ai`. The **self-verify** paths need the agent to run the **EXACT** Node
realigner over a file's rows: over rows streamed from DuckDB for a file the engine holds, and over
the file itself, in the background, for a file too large to load whole (`large-file-check.ts`).
The cheap SQL proxy was proven unable to certify multi-numeric cost cubes (same-type-swap blind spot).
Running byte-identical realigner code on both sides is what lets the agent's realign verdict stand
for the platform's.

## Files
Which files: `realignment.ts` and every platform file it imports, followed to the end. The script reads
that list from the platform source on each run; nothing lists it by hand.

| File | Used on agent? | Purpose |
|---|---|---|
| `integrity/realignment.ts` | **YES** | `realignRows` / `checkRowAlignment`: the per-row realigner (graded score + shift/swap search) |
| `integrity/value-profile.ts` | partial | `scoreValueAgainstProfile` + `ValueProfile` type (runtime). `buildValueProfile` + `ValueProfileSchema` (zod) are **unused** on the agent (profiles arrive pre-built from the platform). |
| `integrity/placeholder-values.ts` | yes (transitively) | `isPlaceholderValue`: which values stand for "no value" when a value is scored |
| `integrity/normalize-string.ts` | no (transitively) | `probeInvisibleCharRate`, used only by `buildValueProfile` |
| `mapping/source-unit.ts` | no (transitively) | `recordedUnit`, used only by `buildValueProfile` |

Runtime entry: import from **`./realigner-runtime`** (the clean API surface).

## Drift = correctness bug
If these diverge from the platform's committed version, the agent's realign verdict is not the
platform's: a file proven under one realigner is served under the other. **Re-sync after ANY
platform change to the realigner or a file it imports:**

```
node scripts/sync-integrity.mjs           # copy from the platform repo + write the stamp
node scripts/sync-integrity.mjs --check   # exit 1 if the copy differs (no copy)
```

The agent sends the stamp's `sourceHash` with each verdict its realigner makes
(`_diag.realignerSourceHash`), so the platform can tell its own realigner's verdict from an
older copy's. `__tests__/vendored-realigner.test.cjs` fails when the stamp does not match the
agent's own copy.

## How it went stale once (2026-11-28)
The copy was taken at be4e7d0. The platform's 2026-11-25 fix (platform landmine "Column realignment
is blind on desktop-agent files") changed `value-profile.ts` and added two imports. The script then
copied three named files and nothing ran `--check`, so the agent never got the fix. With the old
copy, a number was read by how it prints against a profile built from the file's text (a currency
shape for "45.00", say), so every number cell failed its column's pattern and every row of the
10M-row size-test file left the fast path: the realigner took 30.4 s per 1M rows instead of 1.9 s,
and marked every row quarantined where the platform's realigner found them all aligned.
Re-vendored at 8846a660; the script now follows the imports and writes the stamp.
