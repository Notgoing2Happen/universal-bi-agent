#!/usr/bin/env node
/**
 * Copy (or check) the agent's copy of the platform realigner.
 *
 * The agent runs the platform's realigner byte for byte: packages/ai/src/integrity/realignment.ts in the platform repo
 * and every platform file it imports, followed to the end. When the copy differs from the platform's, the agent's
 * check of a file no longer makes the platform's verdict. See packages/agent-core/src/integrity/VENDORED.md.
 *
 *   node scripts/sync-integrity.mjs                # copy from the platform repo, then write the stamp
 *   node scripts/sync-integrity.mjs --check        # exit 1 when the copy differs (copies nothing)
 *   node scripts/sync-integrity.mjs --allow-dirty  # copy even when the platform's files have uncommitted changes
 *
 * Which files: read from the platform's realigner on every run (its relative imports, then theirs), never listed here.
 * Until 2026-11-28 this script copied three named files. The platform's realigner then started importing two more
 * (placeholder-values.ts and ../mapping/source-unit.ts) with its 2026-11-25 fix, and the agent's copy stayed at
 * be4e7d0: 16 times slower on the 10M-row size-test file, and no longer the platform's realigner.
 *
 * The stamp (packages/agent-core/src/integrity/vendored-stamp.ts) names the files, the platform commit that last
 * changed them and a hash of their text (scripts/realigner-closure.cjs). The agent sends the hash with every verdict
 * its realigner makes, so the platform can tell its own realigner's verdict from an older copy's.
 *
 * Platform repo path: AGENT_PLATFORM_REPO env, else the sibling checkout below.
 */
import { readFileSync, writeFileSync, existsSync, mkdirSync } from 'fs';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { createRequire } from 'module';
import { execFileSync } from 'child_process';

const __dirname = dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);
const { closureOf, sourceHash, readAsLf } = require('./realigner-closure.cjs');

const AGENT_CORE = join(__dirname, '..', 'packages', 'agent-core');
const AGENT_SRC = join(AGENT_CORE, 'src');
const PLATFORM_REPO = process.env.AGENT_PLATFORM_REPO || join(__dirname, '..', '..', 'Universal Intelligence');
const PLATFORM_SRC = join(PLATFORM_REPO, 'packages', 'ai', 'src');
const ROOT = 'integrity/realignment.ts';
const STAMP_PATH = join(AGENT_SRC, 'integrity', 'vendored-stamp.ts');
const README_PATH = join(AGENT_SRC, 'integrity', 'VENDORED.md');

const check = process.argv.includes('--check');
const allowDirty = process.argv.includes('--allow-dirty');
const say = (m) => console.log(`[sync-integrity] ${m}`);
const fail = (m, code = 1) => { console.error(`[sync-integrity] ${m}`); process.exit(code); };

if (!existsSync(join(PLATFORM_SRC, ROOT))) {
  fail(`the platform's realigner is not at ${join(PLATFORM_SRC, ROOT)}. Set AGENT_PLATFORM_REPO to the Universal Intelligence checkout.`, 2);
}

const git = (...args) => execFileSync('git', ['-C', PLATFORM_REPO, ...args], { encoding: 'utf8' }).trim();
const platform = closureOf(PLATFORM_SRC, ROOT, AGENT_CORE);
const repoPaths = platform.files.map((f) => `packages/ai/src/${f}`);
const dirty = git('status', '--porcelain', '--', ...repoPaths);
const commit = git('log', '-1', '--format=%H', '--', ...repoPaths);
say(`the platform's realigner is ${platform.files.length} files: ${platform.files.join(', ')}`);
say(`last changed in platform commit ${commit.slice(0, 8)}${dirty ? ' (with uncommitted changes)' : ''}`);

// A package the realigner imports has to be one the agent declares, or the agent's build cannot hold it.
const agentPkg = JSON.parse(readFileSync(join(AGENT_CORE, 'package.json'), 'utf8'));
const undeclared = platform.packages.filter((p) => !(agentPkg.dependencies || {})[p]);
if (undeclared.length) fail(`the realigner imports ${undeclared.join(', ')}, which packages/agent-core/package.json does not list as a dependency`);

// Files the last stamp listed that the platform's realigner no longer imports: left in place, named here.
const previous = existsSync(STAMP_PATH) ? readFileSync(STAMP_PATH, 'utf8') : '';
const previousFiles = [...(previous.match(/files:\s*\[([\s\S]*?)\]/)?.[1] || '').matchAll(/'([^']+)'/g)].map((m) => m[1]);
for (const f of previousFiles.filter((f) => !platform.files.includes(f))) {
  say(`${f}: no longer part of the platform's realigner (left in place; delete it if nothing else imports it)`);
}

let drift = 0;
if (!check && dirty && !allowDirty) {
  fail(`the platform's realigner files have uncommitted changes:\n${dirty}\nCommit them first, so the stamp names a commit that holds what was copied (or pass --allow-dirty).`);
}
for (const f of platform.files) {
  const src = readFileSync(join(PLATFORM_SRC, f), 'utf8');
  const dstPath = join(AGENT_SRC, f);
  if (existsSync(dstPath) && readAsLf(dstPath) === src.replace(/\r\n/g, '\n')) { say(`${f}: same as the platform's`); continue; }
  drift++;
  if (check) { console.error(`[sync-integrity] DIFFERS: ${f} ${existsSync(dstPath) ? 'is not the platform\'s text' : 'is missing from the agent'}`); continue; }
  mkdirSync(dirname(dstPath), { recursive: true });
  writeFileSync(dstPath, src);
  say(`${f}: COPIED (${src.length} bytes)`);
}

const hash = sourceHash(PLATFORM_SRC, platform.files);
const stampedCommit = dirty ? `${commit}+uncommitted` : commit;
const stamp = [
  '// Written by scripts/sync-integrity.mjs: do not edit by hand, run the script.',
  '// Which platform files this copy of the realigner is, the platform commit that last changed them, and a hash of their',
  '// text (scripts/realigner-closure.cjs: the paths sorted, each path then its text with line endings read as LF). The',
  "// agent sends the hash with each verdict its realigner makes, so the platform can tell its own realigner's verdict from",
  "// an older copy's.",
  'export const VENDORED_REALIGNER = {',
  `  platformCommit: '${stampedCommit}',`,
  `  sourceHash: '${hash}',`,
  '  files: [',
  ...platform.files.map((f) => `    '${f}',`),
  '  ],',
  '} as const;',
  '',
].join('\n');

if (check) {
  const agentHash = existsSync(STAMP_PATH) ? (previous.match(/sourceHash:\s*'([0-9a-f]+)'/) || [])[1] : null;
  if (agentHash !== hash) { drift++; console.error(`[sync-integrity] DIFFERS: the stamp's hash is ${agentHash || 'missing'}, the platform's realigner hashes to ${hash}`); }
  if (drift) fail(`${drift} difference(s): run \`node scripts/sync-integrity.mjs\`, then build and release the agent.`);
  say('the agent runs the platform\'s realigner.');
  process.exit(0);
}

if (previous.replace(/\r\n/g, '\n') !== stamp) { writeFileSync(STAMP_PATH, stamp); say(`vendored-stamp.ts: written (hash ${hash.slice(0, 12)})`); }
else say('vendored-stamp.ts: unchanged');

if (existsSync(README_PATH)) {
  const readme = readFileSync(README_PATH, 'utf8');
  const next = readme.replace(/taken at platform commit \*\*[^*]+\*\*/, `taken at platform commit **${stampedCommit.slice(0, 8)}${dirty ? '+uncommitted' : ''}**`);
  if (next !== readme) { writeFileSync(README_PATH, next); say('VENDORED.md: commit restamped'); }
}
say(`done (${drift} file(s) copied).`);
