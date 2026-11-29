/**
 * The executables inside a macOS disk image (.dmg), read without mounting it (2026-11-29).
 *
 * Tauri makes the disk image from the .app and then deletes the .app ("Cleaning …/Universal BI Agent.app" in the build
 * log), so on macOS the sidecar a user installs exists only inside the image. This reads the image the way the v0.1.55 Intel
 * image was read when its arm64 sidecar was found: the UDIF trailer ('koly') names a property list whose `blkx` entries
 * map each partition's blocks; the blocks are decompressed (raw, zero-filled, zlib), and the partition's bytes are searched
 * for 64-bit Mach-O executables. The one with a NODE_SEA segment is the sidecar (a Node single-executable app).
 *
 * A block kind this does not read (bzip2, lzfse, lzma, ADC) is an error, never a skip: an image it cannot read is not one
 * whose sidecar was checked.
 */
import { readFileSync } from 'fs';
import { inflateSync } from 'zlib';

const MACHO_CPU = { 0x01000007: 'x86_64', 0x0100000c: 'arm64' };
const u64 = (buf, at) => Number(buf.readBigUInt64BE(at));

/** Each partition's bytes, decompressed: [{ name, bytes }]. Throws on an image or a block kind it cannot read. */
export function dmgPartitions(image) {
  if (image.length < 512) throw new Error('not a disk image: shorter than its trailer');
  const koly = image.subarray(image.length - 512);
  if (koly.toString('latin1', 0, 4) !== 'koly') throw new Error('not a UDIF disk image: no koly trailer');
  const dataFork = u64(koly, 24);
  const xmlOffset = u64(koly, 216);
  const xmlLength = u64(koly, 224);
  const xml = image.toString('utf8', xmlOffset, xmlOffset + xmlLength);
  const blkxAt = xml.indexOf('<key>blkx</key>');
  if (blkxAt < 0) throw new Error('the disk image lists no partitions (no blkx)');
  const arrayStart = xml.indexOf('<array>', blkxAt);
  const arrayEnd = xml.indexOf('</array>', arrayStart);
  const entries = xml.slice(arrayStart, arrayEnd).split('<dict>').slice(1);
  const out = [];
  for (const entry of entries) {
    const name = (/<key>Name<\/key>\s*<string>([^<]*)<\/string>/.exec(entry) || [])[1] || '?';
    const data = /<key>Data<\/key>\s*<data>([\s\S]*?)<\/data>/.exec(entry);
    if (!data) continue;
    const mish = Buffer.from(data[1].replace(/\s+/g, ''), 'base64');
    if (mish.toString('latin1', 0, 4) !== 'mish') throw new Error(`partition ${name}: no block map (mish)`);
    const partitionData = u64(mish, 24);
    const chunks = mish.readUInt32BE(200);
    const parts = [];
    for (let i = 0; i < chunks; i++) {
      const c = 204 + i * 40;
      const kind = mish.readUInt32BE(c);
      const sectors = u64(mish, c + 16);
      const at = dataFork + partitionData + u64(mish, c + 24);
      const length = u64(mish, c + 32);
      if (kind === 0x80000005) parts.push(inflateSync(image.subarray(at, at + length)));
      else if (kind === 0x00000001) parts.push(image.subarray(at, at + length));
      else if (kind === 0x00000000 || kind === 0x00000002) parts.push(Buffer.alloc(sectors * 512));
      else if (kind === 0x7ffffffe) continue;
      else if (kind === 0xffffffff) break;
      else throw new Error(`partition ${name}: block kind 0x${kind.toString(16)} is not one this reads (raw, zero, zlib)`);
    }
    out.push({ name, bytes: Buffer.concat(parts) });
  }
  return out;
}

/** Every 64-bit Mach-O executable in a run of bytes: [{ at, cpu, segments, sea }]. */
export function machoExecutables(bytes) {
  const found = [];
  const magic = Buffer.from([0xcf, 0xfa, 0xed, 0xfe]);
  for (let at = bytes.indexOf(magic); at !== -1 && at + 32 <= bytes.length; at = bytes.indexOf(magic, at + 4)) {
    const cpu = bytes.readUInt32LE(at + 4);
    const fileType = bytes.readUInt32LE(at + 12);
    const commands = bytes.readUInt32LE(at + 16);
    const commandBytes = bytes.readUInt32LE(at + 20);
    if (!(cpu in MACHO_CPU) || fileType !== 2 || commands === 0 || commands > 512 || commandBytes > 1 << 20) continue;
    const segments = [];
    let p = at + 32;
    for (let i = 0; i < commands && p + 8 <= bytes.length; i++) {
      const cmd = bytes.readUInt32LE(p);
      const size = bytes.readUInt32LE(p + 4);
      if (cmd === 0x19 && p + 24 <= bytes.length) segments.push(bytes.toString('latin1', p + 8, p + 24).replace(/\0+$/, ''));
      if (size < 8) break;
      p += size;
    }
    found.push({ at, cpu: MACHO_CPU[cpu], segments, sea: segments.includes('NODE_SEA') });
  }
  return found;
}

/** The executables inside a disk image file, each with its CPU and whether it is the sidecar (a Node SEA). */
export function dmgExecutables(path) {
  const all = [];
  for (const part of dmgPartitions(readFileSync(path))) {
    for (const exe of machoExecutables(part.bytes)) all.push({ partition: part.name, ...exe });
  }
  return all;
}
