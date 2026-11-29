#!/usr/bin/env node

/**
 * Build a standalone binary from the sidecar using Node.js SEA (Single Executable Application).
 *
 * Steps:
 * 1. Bundle JS to single CJS file (esbuild)
 * 2. Generate SEA blob (node --experimental-sea-config)
 * 3. Copy node binary
 * 4. Inject blob into binary (postject)
 * 5. Move to src-tauri/binaries/ with target triple suffix
 *
 * Usage:
 *   node sidecar/build-binary.mjs                    # Build for current platform
 *   node sidecar/build-binary.mjs --target x86_64-pc-windows-msvc
 */

import { execSync } from 'child_process';
import { copyFileSync, mkdirSync, existsSync, chmodSync, statSync, openSync, readSync, closeSync } from 'fs';
import { resolve, dirname } from 'path';
import { fileURLToPath } from 'url';
import { targetOf, runtimeOf, executableCpus, mismatch } from './binary-cpu.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const desktopDir = resolve(__dirname, '..');
const distDir = resolve(desktopDir, 'dist-sidecar');
const binDir = resolve(desktopDir, 'src-tauri', 'binaries');

// Detect or use provided target triple
function getTargetTriple() {
  const targetArg = process.argv.find(a => a.startsWith('--target'));
  if (targetArg) {
    const idx = process.argv.indexOf(targetArg);
    if (targetArg.includes('=')) return targetArg.split('=')[1];
    return process.argv[idx + 1];
  }

  const platform = process.platform;
  const arch = process.arch;

  if (platform === 'win32') return 'x86_64-pc-windows-msvc';
  if (platform === 'darwin' && arch === 'arm64') return 'aarch64-apple-darwin';
  if (platform === 'darwin') return 'x86_64-apple-darwin';
  if (platform === 'linux') return 'x86_64-unknown-linux-gnu';

  throw new Error(`Unsupported platform: ${platform}/${arch}`);
}

const isWindows = process.platform === 'win32';
const targetTriple = getTargetTriple();

// The sidecar's runtime is THIS Node binary (step 3), so it runs only on this machine's system and CPU. A build for another
// one is refused before it starts: the macOS Intel job ran on an Apple Silicon runner from 2026-04-24, and every Intel image
// to v0.1.55 shipped an arm64 sidecar an Intel Mac cannot run (binary-cpu.mjs).
const target = targetOf(targetTriple);
const runtime = runtimeOf();
if (target.os !== runtime.os || target.cpu !== runtime.cpu) {
  console.error(
    `ERROR: the sidecar for ${targetTriple} must be built by a ${target.os} ${target.cpu} Node, because that Node becomes ` +
    `its runtime; this one is ${runtime.os} ${runtime.cpu} (${process.execPath}). Build it on a ${target.cpu} machine.`,
  );
  process.exit(1);
}
const ext = targetTriple.includes('windows') ? '.exe' : '';

console.log(`Building sidecar binary for: ${targetTriple}`);

// Step 1: Bundle JS
console.log('[1/5] Bundling JS with esbuild...');
execSync('node sidecar/build.mjs', { cwd: desktopDir, stdio: 'inherit' });

// Step 2: Generate SEA blob
console.log('[2/5] Generating SEA blob...');
execSync('node --experimental-sea-config sidecar/sea-config.json', {
  cwd: desktopDir,
  stdio: 'inherit',
});

// Step 3: Copy node binary
console.log('[3/5] Copying Node.js binary...');
mkdirSync(binDir, { recursive: true });

const nodeBin = process.execPath;
const outputName = `universal-bi-sidecar-${targetTriple}${ext}`;
const outputPath = resolve(binDir, outputName);

// The SEA's runtime IS this Node binary — log the exact version so the embedded
// runtime is auditable from the build log. A drifting patch here caused the v0.1.41
// child_process spawn hang; NODE_VERSION is pinned in release-desktop.yml to prevent it.
console.log(`  Embedding Node runtime: ${process.version} (${nodeBin})`);
copyFileSync(nodeBin, outputPath);

// On macOS, remove codesign before injecting
if (process.platform === 'darwin') {
  console.log('  Removing macOS code signature...');
  try {
    execSync(`codesign --remove-signature "${outputPath}"`, { stdio: 'inherit' });
  } catch {
    // May fail if not signed, that's ok
  }
}

// Make executable on Unix
if (!isWindows) {
  chmodSync(outputPath, 0o755);
}

// Step 4: Inject SEA blob
console.log('[4/5] Injecting SEA blob into binary...');
const blobPath = resolve(distDir, 'universal-bi-sidecar.blob');
const sentinel = 'NODE_SEA_FUSE_fce680ab2cc467b6e072b8b5df1996b2';

// postject args differ by platform
const machoFlag = process.platform === 'darwin' ? '--macho-segment-name NODE_SEA' : '';

try {
  execSync(
    `npx postject "${outputPath}" NODE_SEA_BLOB "${blobPath}" --sentinel-fuse ${sentinel} ${machoFlag}`,
    { cwd: desktopDir, stdio: 'inherit' }
  );
} catch (err) {
  console.error('postject failed. Ensure postject is installed: npx postject --help');
  process.exit(1);
}

// On macOS, re-sign with ad-hoc signature
if (process.platform === 'darwin') {
  console.log('  Re-signing binary for macOS...');
  execSync(`codesign --sign - "${outputPath}"`, { stdio: 'inherit' });
}

// Step 5: Verify
console.log('[5/5] Verifying...');
const stat = existsSync(outputPath);
if (!stat) {
  console.error(`ERROR: Binary not found at ${outputPath}`);
  process.exit(1);
}

// The binary built, read back: its header names the CPU it runs on.
const head = Buffer.alloc(4096);
const fd = openSync(outputPath, 'r');
const headBytes = readSync(fd, head, 0, head.length, 0);
closeSync(fd);
const built = executableCpus(head.subarray(0, headBytes));
const wrong = mismatch(built, target);
if (wrong) {
  console.error(`ERROR: the sidecar built at ${outputPath} does not run on ${targetTriple}: ${wrong}.`);
  process.exit(1);
}
console.log(`  Runs on: ${built.os} ${built.cpus.join(', ')} (${built.format} header)`);

const size = (statSync(outputPath).size / 1024 / 1024).toFixed(1);
console.log(`\nSidecar binary built successfully!`);
console.log(`  Path:   ${outputPath}`);
console.log(`  Target: ${targetTriple}`);
console.log(`  Size:   ${size} MB`);
