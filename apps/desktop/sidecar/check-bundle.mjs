#!/usr/bin/env node
/**
 * The sidecar the app was bundled with runs on the target (2026-11-29). build-binary.mjs checks the binary it builds; this
 * checks the copies Tauri put in the build: the one beside the app's executable and, on macOS, the one inside the .app the
 * disk image is made from. Every Intel disk image from 2026-04-24 to v0.1.55 held an arm64 sidecar (binary-cpu.mjs).
 *
 * Usage: node sidecar/check-bundle.mjs --target x86_64-apple-darwin   (from apps/desktop, after the Tauri build)
 *        --dir <path> reads another build folder in place of src-tauri/target/<triple>/release (the test's fixtures).
 */
import { readdirSync, openSync, readSync, closeSync, existsSync } from 'fs';
import { resolve, dirname, join, relative } from 'path';
import { fileURLToPath } from 'url';
import { targetOf, executableCpus, mismatch } from './binary-cpu.mjs';

const desktopDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const arg = process.argv.indexOf('--target');
const triple = arg >= 0 ? process.argv[arg + 1] : null;
if (!triple) { console.error('usage: check-bundle.mjs --target <triple>'); process.exit(2); }
const target = targetOf(triple);
const dirArg = process.argv.indexOf('--dir');
const releaseDir = dirArg >= 0 ? resolve(process.argv[dirArg + 1]) : resolve(desktopDir, 'src-tauri', 'target', triple, 'release');
if (!existsSync(releaseDir)) { console.error(`ERROR: no build at ${releaseDir}`); process.exit(1); }

/** Every file named like the sidecar under the build's output, skipping Rust's own build folders. */
function sidecars(dir, out = []) {
  for (const e of readdirSync(dir, { withFileTypes: true })) {
    const p = join(dir, e.name);
    if (e.isDirectory()) {
      if (!['build', 'deps', 'incremental', '.fingerprint', 'examples'].includes(e.name)) sidecars(p, out);
    } else if (/^universal-bi-sidecar(\.exe)?$/.test(e.name)) {
      out.push(p);
    }
  }
  return out;
}

const found = sidecars(releaseDir);
if (found.length === 0) { console.error(`ERROR: no bundled sidecar under ${releaseDir}`); process.exit(1); }
let bad = 0;
for (const file of found) {
  const head = Buffer.alloc(4096);
  const fd = openSync(file, 'r');
  const n = readSync(fd, head, 0, head.length, 0);
  closeSync(fd);
  const exe = executableCpus(head.subarray(0, n));
  const wrong = mismatch(exe, target);
  console.log(`  ${relative(desktopDir, file)}: ${exe.format} ${exe.cpus.join(', ') || '?'}${wrong ? '  <- ' + wrong : ''}`);
  if (wrong) bad++;
}
if (bad) { console.error(`ERROR: ${bad} bundled sidecar(s) do not run on ${triple}.`); process.exit(1); }
console.log(`Every bundled sidecar runs on ${triple} (${found.length} checked).`);
