#!/usr/bin/env node
/**
 * The sidecar the app ships with runs on the target (2026-11-29). build-binary.mjs checks the binary it builds; this checks
 * what users download, read the way each bundle holds it:
 *   - Linux: the copies in the AppImage's folder and the .deb's data folder, which stay beside the bundles.
 *   - macOS: inside each disk image (dmg-read.mjs). Tauri deletes the .app it made the image from, so the image is the only
 *     place the sidecar is; both the sidecar (the Node SEA) and the app's own executable must be the target's CPU.
 *   - Windows: the bundles are installers (NSIS, MSI), which pack src-tauri/binaries/universal-bi-sidecar-<triple>.exe; that
 *     file is read, and an installer must exist.
 * Every Intel disk image from 2026-04-24 to v0.1.55 held an arm64 sidecar (binary-cpu.mjs); its image fails this check.
 *
 * Usage: node sidecar/check-bundle.mjs --target x86_64-apple-darwin   (from apps/desktop, after the Tauri build)
 *        --dir <path> reads another build folder in place of src-tauri/target/<triple>/release, and --binaries <path>
 *        another folder in place of src-tauri/binaries (the test's fixtures).
 */
import { readdirSync, openSync, readSync, closeSync, existsSync } from 'fs';
import { resolve, dirname, join, relative } from 'path';
import { fileURLToPath } from 'url';
import { targetOf, executableCpus, mismatch } from './binary-cpu.mjs';
import { dmgExecutables } from './dmg-read.mjs';

const desktopDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const arg = process.argv.indexOf('--target');
const triple = arg >= 0 ? process.argv[arg + 1] : null;
if (!triple) { console.error('usage: check-bundle.mjs --target <triple>'); process.exit(2); }
const target = targetOf(triple);
const dirArg = process.argv.indexOf('--dir');
const releaseDir = dirArg >= 0 ? resolve(process.argv[dirArg + 1]) : resolve(desktopDir, 'src-tauri', 'target', triple, 'release');
if (!existsSync(releaseDir)) { console.error(`ERROR: no build at ${releaseDir}`); process.exit(1); }

/** Every file under a folder whose name matches, skipping Rust's own build folders. */
function filesNamed(dir, pattern, out = []) {
  for (const e of readdirSync(dir, { withFileTypes: true })) {
    const p = join(dir, e.name);
    if (e.isDirectory()) {
      if (!['build', 'deps', 'incremental', '.fingerprint', 'examples'].includes(e.name)) filesNamed(p, pattern, out);
    } else if (pattern.test(e.name)) {
      out.push(p);
    }
  }
  return out;
}
const headOf = (file) => {
  const head = Buffer.alloc(4096);
  const fd = openSync(file, 'r');
  const n = readSync(fd, head, 0, head.length, 0);
  closeSync(fd);
  return executableCpus(head.subarray(0, n));
};

/** [label, { format, os, cpus }] for each sidecar (and, in a disk image, each app executable) a user would get. */
const checked = [];
for (const file of filesNamed(releaseDir, /^universal-bi-sidecar(\.exe)?$/)) checked.push([relative(desktopDir, file), headOf(file)]);
for (const image of filesNamed(releaseDir, /\.dmg$/)) {
  const label = relative(desktopDir, image);
  let exes;
  try {
    exes = dmgExecutables(image);
  } catch (e) {
    console.error(`ERROR: ${label} could not be read: ${e.message}`);
    process.exit(1);
  }
  const sea = exes.filter((x) => x.sea);
  if (sea.length === 0) { console.error(`ERROR: ${label} holds no sidecar (no Node single-executable app inside)`); process.exit(1); }
  for (const x of exes) checked.push([`${label} > ${x.sea ? 'sidecar' : 'executable'} at ${x.at}`, { format: 'macho', os: 'darwin', cpus: [x.cpu] }]);
}
if (target.os === 'win32') {
  const installers = filesNamed(releaseDir, /(-setup\.exe|\.msi)$/i);
  const binArg = process.argv.indexOf('--binaries');
  const binariesDir = binArg >= 0 ? resolve(process.argv[binArg + 1]) : resolve(desktopDir, 'src-tauri', 'binaries');
  const packed = join(binariesDir, `universal-bi-sidecar-${triple}.exe`);
  if (installers.length > 0) {
    if (!existsSync(packed)) { console.error(`ERROR: the installers pack ${packed}, which is not there`); process.exit(1); }
    checked.push([`${relative(desktopDir, packed)} (packed by ${installers.map((i) => i.split(/[\\/]/).pop()).join(', ')})`, headOf(packed)]);
  }
}

if (checked.length === 0) { console.error(`ERROR: no bundled sidecar under ${releaseDir}`); process.exit(1); }
let bad = 0;
for (const [label, exe] of checked) {
  const wrong = mismatch(exe, target);
  console.log(`  ${label}: ${exe.format} ${exe.cpus.join(', ') || '?'}${wrong ? '  <- ' + wrong : ''}`);
  if (wrong) bad++;
}
if (bad) { console.error(`ERROR: ${bad} of what this build ships does not run on ${triple}.`); process.exit(1); }
console.log(`Everything this build ships runs on ${triple} (${checked.length} checked).`);
