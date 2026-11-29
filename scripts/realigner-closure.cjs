/**
 * Which files the realigner is made of, and a hash of their text. Shared by scripts/sync-integrity.mjs (which copies
 * them from the platform) and packages/agent-core/__tests__/vendored-realigner.test.cjs (which checks the agent's
 * stamp against its own copy). The platform computes the same hash the same way over its own files; keep the two
 * identical (Universal Intelligence: packages/ai/src/integrity/realigner-source-hash.ts).
 *
 *   closureOf(srcDir, root, tsFromDir)
 *     -> { files, packages }: every file reached from `root` through relative imports (paths relative to srcDir,
 *        '/'-separated, sorted), and the package names those files import (sorted).
 *   sourceHash(srcDir, files)
 *     -> sha256 hex over the files in sorted order, each as: its path, '\n', its text with CRLF read as LF, '\n'.
 *
 * Imports are read with TypeScript's own scanner (ts.preProcessFile): it reads import, export ... from, import() and
 * require(), and skips comments and strings, which a regular expression would not.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

function loadTypescript(fromDir) {
  return require(require.resolve('typescript', { paths: [fromDir] }));
}

function resolveRelative(srcDir, fromRel, spec) {
  const base = path.posix.normalize(path.posix.join(path.posix.dirname(fromRel), spec));
  if (base === '..' || base.startsWith('../')) {
    throw new Error(`${fromRel} imports ${spec}, which is outside ${srcDir}`);
  }
  const candidates = /\.(ts|tsx)$/.test(base) ? [base] : [base + '.ts', base + '.tsx', base + '/index.ts'];
  for (const c of candidates) if (fs.existsSync(path.join(srcDir, c))) return c;
  throw new Error(`${fromRel} imports ${spec}: none of ${candidates.join(', ')} exists under ${srcDir}`);
}

function closureOf(srcDir, root, tsFromDir) {
  const ts = loadTypescript(tsFromDir || srcDir);
  const files = new Set();
  const packages = new Set();
  const queue = [root];
  while (queue.length) {
    const rel = queue.shift();
    if (files.has(rel)) continue;
    files.add(rel);
    const text = fs.readFileSync(path.join(srcDir, rel), 'utf8');
    for (const { fileName: spec } of ts.preProcessFile(text, true, true).importedFiles) {
      if (spec.startsWith('.')) queue.push(resolveRelative(srcDir, rel, spec));
      else packages.add(spec);
    }
  }
  return { files: [...files].sort(), packages: [...packages].sort() };
}

function readAsLf(file) {
  return fs.readFileSync(file, 'utf8').replace(/\r\n/g, '\n');
}

function sourceHash(srcDir, files) {
  const h = crypto.createHash('sha256');
  for (const rel of [...files].sort()) h.update(rel + '\n' + readAsLf(path.join(srcDir, rel)) + '\n');
  return h.digest('hex');
}

module.exports = { closureOf, sourceHash, readAsLf };
