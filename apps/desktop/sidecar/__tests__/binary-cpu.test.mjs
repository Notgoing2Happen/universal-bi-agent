/**
 * The sidecar is built only for the CPU of the Node that builds it, and its header is read back (2026-11-29).
 *
 * Every macOS Intel disk image from 2026-04-24 to v0.1.55 held an arm64 sidecar, because the job ran on an Apple Silicon
 * runner and the sidecar's runtime is the runner's own Node (binary-cpu.mjs). These check the reader on headers of every
 * format, on a real binary (the Node running this test), and that build-binary.mjs refuses a target this machine's Node
 * cannot run, before it builds anything.
 *
 * Run: node apps/desktop/sidecar/__tests__/binary-cpu.test.mjs
 */
import assert from 'assert';
import { readFileSync, openSync, readSync, closeSync, mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'fs';
import { spawnSync } from 'child_process';
import { resolve, dirname, join } from 'path';
import { tmpdir } from 'os';
import { deflateSync } from 'zlib';
import { fileURLToPath } from 'url';
import { targetOf, runtimeOf, executableCpus, mismatch } from '../binary-cpu.mjs';
import { dmgExecutables } from '../dmg-read.mjs';

const here = dirname(fileURLToPath(import.meta.url));
let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };

/** A PE header: 'MZ', e_lfanew at 0x3c, then 'PE\0\0' and the machine. */
function pe(machine) {
  const b = Buffer.alloc(0x100);
  b.write('MZ', 0, 'latin1');
  b.writeUInt32LE(0x80, 0x3c);
  b.writeUInt32LE(0x00004550, 0x80);
  b.writeUInt16LE(machine, 0x84);
  return b;
}
function elf(machine) {
  const b = Buffer.alloc(64);
  b.set([0x7f, 0x45, 0x4c, 0x46, 2, 1], 0);
  b.writeUInt16LE(machine, 18);
  return b;
}
function macho(cpu) {
  const b = Buffer.alloc(32);
  b.writeUInt32LE(0xfeedfacf, 0);
  b.writeUInt32LE(cpu, 4);
  return b;
}
function fat(cpus) {
  const b = Buffer.alloc(8 + cpus.length * 20);
  b.writeUInt32BE(0xcafebabe, 0);
  b.writeUInt32BE(cpus.length, 4);
  cpus.forEach((c, i) => b.writeUInt32BE(c, 8 + i * 20));
  return b;
}

console.log('binary-cpu:');

assert.deepStrictEqual(targetOf('x86_64-pc-windows-msvc'), { os: 'win32', cpu: 'x86_64' });
assert.deepStrictEqual(targetOf('x86_64-apple-darwin'), { os: 'darwin', cpu: 'x86_64' });
assert.deepStrictEqual(targetOf('aarch64-apple-darwin'), { os: 'darwin', cpu: 'arm64' });
assert.deepStrictEqual(targetOf('x86_64-unknown-linux-gnu'), { os: 'linux', cpu: 'x86_64' });
assert.throws(() => targetOf('riscv64gc-unknown-linux-gnu'));
ok('a target triple names its system and CPU; an unknown one is refused');

assert.deepStrictEqual(executableCpus(pe(0x8664)).cpus, ['x86_64']);
assert.deepStrictEqual(executableCpus(pe(0xaa64)).cpus, ['arm64']);
assert.deepStrictEqual(executableCpus(elf(62)), { format: 'elf', os: 'linux', cpus: ['x86_64'] });
assert.deepStrictEqual(executableCpus(elf(183)).cpus, ['arm64']);
assert.deepStrictEqual(executableCpus(macho(0x01000007)), { format: 'macho', os: 'darwin', cpus: ['x86_64'] });
assert.deepStrictEqual(executableCpus(macho(0x0100000c)).cpus, ['arm64']);
assert.deepStrictEqual(executableCpus(fat([0x01000007, 0x0100000c])), { format: 'macho-fat', os: 'darwin', cpus: ['x86_64', 'arm64'] });
const javaClass = Buffer.from([0xca, 0xfe, 0xba, 0xbe, 0x00, 0x00, 0x00, 0x41]);
assert.strictEqual(executableCpus(javaClass).format, 'unknown');
assert.strictEqual(executableCpus(Buffer.from('#!/bin/sh\n')).format, 'unknown');
ok('PE, ELF, Mach-O and universal headers are read; a Java class file and a script are not executables');

// The v0.1.55 Intel image: its sidecar's header said arm64.
assert.match(mismatch(executableCpus(macho(0x0100000c)), targetOf('x86_64-apple-darwin')), /built for arm64, and the target is x86_64/);
assert.strictEqual(mismatch(executableCpus(macho(0x01000007)), targetOf('x86_64-apple-darwin')), null);
assert.strictEqual(mismatch(executableCpus(fat([0x01000007, 0x0100000c])), targetOf('x86_64-apple-darwin')), null);
assert.match(mismatch(executableCpus(pe(0x8664)), targetOf('x86_64-apple-darwin')), /pe executable \(win32\)/);
ok("an arm64 sidecar is refused for an Intel Mac, an x86_64 or universal one is not, and a Windows binary is not a Mac's");

{
  const head = Buffer.alloc(4096);
  const fd = openSync(process.execPath, 'r');
  const n = readSync(fd, head, 0, head.length, 0);
  closeSync(fd);
  const exe = executableCpus(head.subarray(0, n));
  const runtime = runtimeOf();
  assert.strictEqual(exe.os, runtime.os, `the reader names this Node's system (${JSON.stringify(exe)})`);
  assert.ok(exe.cpus.includes(runtime.cpu), `the reader names this Node's CPU (${JSON.stringify(exe)})`);
  ok(`the Node running this test reads as ${exe.os} ${exe.cpus.join(', ')}, its own system and CPU`);
}

{
  const runtime = runtimeOf();
  const other = runtime.os === 'darwin' ? (runtime.cpu === 'arm64' ? 'x86_64-apple-darwin' : 'aarch64-apple-darwin') : 'aarch64-apple-darwin';
  const res = spawnSync(process.execPath, [resolve(here, '..', 'build-binary.mjs'), '--target', other], { cwd: resolve(here, '..', '..'), encoding: 'utf8', timeout: 60_000 });
  assert.strictEqual(res.status, 1, `exit ${res.status}: ${res.stdout}${res.stderr}`);
  assert.match(res.stderr, /must be built by a darwin (arm64|x86_64) Node, because that Node becomes its runtime/);
  assert.doesNotMatch(res.stdout, /Bundling JS/);
  ok(`build-binary.mjs refuses ${other} on this ${runtime.os} ${runtime.cpu} machine, before it bundles anything`);
}

// check-bundle.mjs reads every bundled copy: an Intel build whose .app holds an arm64 sidecar fails, an x86_64 one passes.
{
  const tmp = mkdtempSync(join(tmpdir(), 'bundle-check-'));
  const appDir = join(tmp, 'bundle', 'macos', 'Universal BI Agent.app', 'Contents', 'MacOS');
  mkdirSync(appDir, { recursive: true });
  const run = () => spawnSync(process.execPath, [resolve(here, '..', 'check-bundle.mjs'), '--target', 'x86_64-apple-darwin', '--dir', tmp], { encoding: 'utf8', timeout: 30_000 });
  writeFileSync(join(tmp, 'universal-bi-sidecar'), macho(0x01000007));
  writeFileSync(join(appDir, 'universal-bi-sidecar'), macho(0x0100000c));
  let res = run();
  assert.strictEqual(res.status, 1, res.stdout + res.stderr);
  assert.match(res.stdout, /Universal BI Agent\.app.*built for arm64, and the target is x86_64/);
  writeFileSync(join(appDir, 'universal-bi-sidecar'), macho(0x01000007));
  res = run();
  assert.strictEqual(res.status, 0, res.stdout + res.stderr);
  assert.match(res.stdout, /Everything this build ships runs on x86_64-apple-darwin \(2 checked\)/);
  const empty = mkdtempSync(join(tmpdir(), 'bundle-check-'));
  res = spawnSync(process.execPath, [resolve(here, '..', 'check-bundle.mjs'), '--target', 'x86_64-apple-darwin', '--dir', empty], { encoding: 'utf8', timeout: 30_000 });
  assert.strictEqual(res.status, 1);
  assert.match(res.stderr, /no bundled sidecar/);
  rmSync(tmp, { recursive: true, force: true });
  rmSync(empty, { recursive: true, force: true });
  ok('check-bundle.mjs fails an Intel bundle whose .app holds an arm64 sidecar, passes an x86_64 one, and fails a bundle with none');
}

// A disk image: Tauri deletes the .app it made the image from, so the image is read (dmg-read.mjs). An image built here:
// a zlib block holding Mach-O executables, a block map (mish) in a property list, and the UDIF trailer (koly).
{
  const ARM = 0x0100000c;
  const X86 = 0x01000007;
  const image = (executables) => {
    const partition = Buffer.concat(executables.map(({ cpu, sea }) => {
      const b = Buffer.alloc(4096);
      b.writeUInt32LE(0xfeedfacf, 0);
      b.writeUInt32LE(cpu, 4);
      b.writeUInt32LE(2, 12); // an executable
      const segments = sea ? ['__TEXT', 'NODE_SEA'] : ['__TEXT'];
      b.writeUInt32LE(segments.length, 16);
      b.writeUInt32LE(segments.length * 72, 20);
      segments.forEach((s, i) => { b.writeUInt32LE(0x19, 32 + i * 72); b.writeUInt32LE(72, 36 + i * 72); b.write(s, 40 + i * 72, 'latin1'); });
      return b;
    }));
    const zlibBlock = deflateSync(partition);
    const mish = Buffer.alloc(204 + 2 * 40);
    mish.write('mish', 0, 'latin1');
    mish.writeUInt32BE(2, 200);
    mish.writeUInt32BE(0x80000005, 204);
    mish.writeBigUInt64BE(BigInt(partition.length / 512), 220);
    mish.writeBigUInt64BE(BigInt(zlibBlock.length), 236);
    mish.writeUInt32BE(0xffffffff, 244);
    const xml = Buffer.from('<?xml version="1.0"?><plist version="1.0"><dict><key>resource-fork</key><dict><key>blkx</key><array>'
      + `<dict><key>Name</key><string>disk image (Apple_HFS : 4)</string><key>Data</key><data>${mish.toString('base64')}</data></dict>`
      + '</array></dict></dict></plist>');
    const koly = Buffer.alloc(512);
    koly.write('koly', 0, 'latin1');
    koly.writeBigUInt64BE(BigInt(zlibBlock.length), 216);
    koly.writeBigUInt64BE(BigInt(xml.length), 224);
    return Buffer.concat([zlibBlock, xml, koly]);
  };
  const exes = dmgExecutables;
  const tmp = mkdtempSync(join(tmpdir(), 'dmg-check-'));
  const dmgDir = join(tmp, 'bundle', 'dmg');
  mkdirSync(dmgDir, { recursive: true });
  const dmg = join(dmgDir, 'Universal BI Agent_0.1.60_x64.dmg');
  const run = () => spawnSync(process.execPath, [resolve(here, '..', 'check-bundle.mjs'), '--target', 'x86_64-apple-darwin', '--dir', tmp], { encoding: 'utf8', timeout: 30_000 });

  writeFileSync(dmg, image([{ cpu: ARM, sea: true }, { cpu: X86, sea: false }]));
  assert.deepStrictEqual(exes(dmg).map((x) => [x.cpu, x.sea]), [['arm64', true], ['x86_64', false]]);
  let res = run();
  assert.strictEqual(res.status, 1, res.stdout + res.stderr);
  assert.match(res.stdout, /sidecar at \d+: macho arm64  <- it is built for arm64, and the target is x86_64/);
  writeFileSync(dmg, image([{ cpu: X86, sea: true }, { cpu: X86, sea: false }]));
  res = run();
  assert.strictEqual(res.status, 0, res.stdout + res.stderr);
  assert.match(res.stdout, /Everything this build ships runs on x86_64-apple-darwin \(2 checked\)/);
  writeFileSync(dmg, image([{ cpu: X86, sea: false }]));
  res = run();
  assert.strictEqual(res.status, 1);
  assert.match(res.stderr, /holds no sidecar/);
  writeFileSync(dmg, Buffer.from('not a disk image'));
  res = run();
  assert.strictEqual(res.status, 1);
  assert.match(res.stderr, /could not be read/);
  rmSync(tmp, { recursive: true, force: true });
  ok('a disk image is read: an arm64 sidecar fails the Intel check, an x86_64 one passes, no sidecar or no image fails');
}

// The v0.1.55 images themselves, when they are at hand (set V0155_DMG_DIR to a folder holding both).
if (process.env.V0155_DMG_DIR) {
  const intel = dmgExecutables(join(process.env.V0155_DMG_DIR, 'Universal.BI.Agent_0.1.55_x64.dmg'));
  assert.deepStrictEqual(intel.map((x) => [x.cpu, x.sea]), [['arm64', true], ['x86_64', false]]);
  const arm = dmgExecutables(join(process.env.V0155_DMG_DIR, 'Universal.BI.Agent_0.1.55_aarch64.dmg'));
  assert.deepStrictEqual(arm.map((x) => [x.cpu, x.sea]), [['arm64', true], ['arm64', false]]);
  ok("v0.1.55's Intel image holds an arm64 sidecar beside an x86_64 app; its Apple Silicon image is arm64 throughout");
} else {
  console.log("  - v0.1.55's own images not read (set V0155_DMG_DIR to the folder holding them)");
}

// Windows: the bundles are installers, which pack src-tauri/binaries/universal-bi-sidecar-<triple>.exe; that file is read.
{
  const tmp = mkdtempSync(join(tmpdir(), 'win-check-'));
  mkdirSync(join(tmp, 'build', 'bundle', 'nsis'), { recursive: true });
  mkdirSync(join(tmp, 'binaries'));
  writeFileSync(join(tmp, 'build', 'bundle', 'nsis', 'Universal BI Agent_0.1.60_x64-setup.exe'), 'an installer');
  const packed = join(tmp, 'binaries', 'universal-bi-sidecar-x86_64-pc-windows-msvc.exe');
  const run = () => spawnSync(process.execPath, [resolve(here, '..', 'check-bundle.mjs'), '--target', 'x86_64-pc-windows-msvc', '--dir', join(tmp, 'build'), '--binaries', join(tmp, 'binaries')], { encoding: 'utf8', timeout: 30_000 });
  writeFileSync(packed, pe(0xaa64));
  let res = run();
  assert.strictEqual(res.status, 1, res.stdout + res.stderr);
  assert.match(res.stdout, /packed by Universal BI Agent_0\.1\.60_x64-setup\.exe\): pe arm64  <- it is built for arm64/);
  writeFileSync(packed, pe(0x8664));
  res = run();
  assert.strictEqual(res.status, 0, res.stdout + res.stderr);
  rmSync(packed);
  res = run();
  assert.strictEqual(res.status, 1);
  assert.match(res.stderr, /which is not there/);
  rmSync(tmp, { recursive: true, force: true });
  ok('a Windows build reads the sidecar its installers pack: arm64 fails, x86_64 passes, a missing one fails');
}

// The release job for the Intel Mac runs on an Intel runner, and checks the sidecar it bundled.
{
  const yml = readFileSync(resolve(here, '..', '..', '..', '..', '.github', 'workflows', 'release-desktop.yml'), 'utf8');
  const intel = /- name: macOS Intel[\s\S]*?runner: (\S+)\s*\n\s*target: x86_64-apple-darwin/.exec(yml);
  assert.ok(intel, 'the workflow has a macOS Intel job building x86_64-apple-darwin');
  assert.match(intel[1], /-intel$|^macos-13$|-large$/, `the Intel job runs on ${intel[1]}, an Apple Silicon runner`);
  assert.match(yml, /node sidecar\/check-bundle\.mjs --target \$\{\{ matrix\.platform\.target \}\}/);
  ok(`the Intel job runs on ${intel[1]}, and every job checks the sidecar it bundled`);
}

console.log(`\n${pass} passed`);
