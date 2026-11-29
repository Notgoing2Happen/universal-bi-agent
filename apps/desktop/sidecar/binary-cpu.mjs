/**
 * Which CPU an executable is built for, read from its header, and which CPU and system a Rust target triple names
 * (2026-11-29).
 *
 * The sidecar's runtime is the Node binary that builds it: build-binary.mjs copies process.execPath, whatever target it is
 * asked for. From 2026-04-24 the "macOS Intel" job ran on GitHub's macos-14 runner, an Apple Silicon machine, so every Intel
 * disk image from then to v0.1.55 held an x86_64 app with an arm64 sidecar, which an Intel Mac cannot run (read back from
 * the v0.1.55 release asset: the app's executable x86_64, the sidecar's arm64). Nothing checked. Then macos-14 was retired
 * (2026-11-02), and v0.1.56 to v0.1.59 had no Intel build at all: the job was cancelled before it started.
 */

const MACHO_CPU = { 0x01000007: 'x86_64', 0x0100000c: 'arm64' };
const NODE_ARCH = { x64: 'x86_64', arm64: 'arm64' };

/** The system and CPU a Rust target triple names: { os: 'win32' | 'darwin' | 'linux', cpu: 'x86_64' | 'arm64' }. */
export function targetOf(triple) {
  const cpu = triple.startsWith('x86_64-') ? 'x86_64' : triple.startsWith('aarch64-') ? 'arm64' : null;
  const os = triple.includes('-windows') ? 'win32' : triple.includes('-apple-darwin') ? 'darwin' : triple.includes('-linux') ? 'linux' : null;
  if (!cpu || !os) throw new Error(`Unknown target triple: ${triple}`);
  return { os, cpu };
}

/** The system and CPU of a Node runtime, in the same words (process.platform, process.arch by default). */
export function runtimeOf(platform = process.platform, arch = process.arch) {
  return { os: platform, cpu: NODE_ARCH[arch] ?? arch };
}

/**
 * The format and CPUs of an executable, from the first bytes of its file: { format: 'pe' | 'elf' | 'macho' | 'macho-fat' |
 * 'unknown', os, cpus }. A universal (fat) Mach-O lists each CPU it holds.
 */
export function executableCpus(buf) {
  if (buf.length >= 0x40 && buf[0] === 0x4d && buf[1] === 0x5a) {
    const pe = buf.readUInt32LE(0x3c);
    if (pe + 6 <= buf.length && buf.readUInt32LE(pe) === 0x00004550) {
      const machine = buf.readUInt16LE(pe + 4);
      const cpu = machine === 0x8664 ? 'x86_64' : machine === 0xaa64 ? 'arm64' : machine === 0x014c ? 'x86' : `pe-0x${machine.toString(16)}`;
      return { format: 'pe', os: 'win32', cpus: [cpu] };
    }
  }
  if (buf.length >= 20 && buf[0] === 0x7f && buf[1] === 0x45 && buf[2] === 0x4c && buf[3] === 0x46) {
    const machine = buf[5] === 2 ? buf.readUInt16BE(18) : buf.readUInt16LE(18);
    const cpu = machine === 62 ? 'x86_64' : machine === 183 ? 'arm64' : `elf-${machine}`;
    return { format: 'elf', os: 'linux', cpus: [cpu] };
  }
  if (buf.length >= 8 && buf.readUInt32LE(0) === 0xfeedfacf) {
    const cpu = buf.readUInt32LE(4);
    return { format: 'macho', os: 'darwin', cpus: [MACHO_CPU[cpu] ?? `macho-0x${cpu.toString(16)}`] };
  }
  // A universal binary: big-endian 0xCAFEBABE, then the number of CPUs (a Java class file has the same magic and a version
  // number far above any count of CPUs here).
  if (buf.length >= 8 && buf.readUInt32BE(0) === 0xcafebabe && buf.readUInt32BE(4) > 0 && buf.readUInt32BE(4) < 16) {
    const n = buf.readUInt32BE(4);
    const cpus = [];
    for (let i = 0; i < n && 8 + i * 20 + 4 <= buf.length; i++) {
      const cpu = buf.readUInt32BE(8 + i * 20);
      cpus.push(MACHO_CPU[cpu] ?? `macho-0x${cpu.toString(16)}`);
    }
    return { format: 'macho-fat', os: 'darwin', cpus };
  }
  return { format: 'unknown', os: null, cpus: [] };
}

/** Why an executable does not run on a target's system and CPU, or null when it does. */
export function mismatch(exe, target) {
  if (exe.os !== target.os) return `it is a ${exe.format} executable (${exe.os ?? 'unknown system'}), and the target is ${target.os}`;
  if (!exe.cpus.includes(target.cpu)) return `it is built for ${exe.cpus.join(' and ') || 'no CPU it names'}, and the target is ${target.cpu}`;
  return null;
}
