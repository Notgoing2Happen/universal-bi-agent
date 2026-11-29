/**
 * The agent answers other requests while a big file is being checked (2026-11-29).
 *
 * On prod, questions asked while a big file's check ran failed: a raw read of the 628 MB file hashed the whole file before
 * the size check refused it, one 64 KB piece per turn of the read server's event loop, and each turn waited for a batch of
 * the check's work. Measured on the owner's machine during two checks: the 413 took 157.8 s (1.1 s on an idle agent), far
 * past the relay's 30 s, and the platform saw "Agent query timed out" instead of the refusal that sends a question to the
 * agent's engine.
 *
 *   1. A raw read of a file over the load-whole line is refused from its size, before any byte of it is read (no hash),
 *      while two checks run.
 *   2. A raw read of a file under the line still gets its rows while the checks run.
 *   3. The read server's event loop keeps turning while the checks run (each pass gives a turn every few milliseconds).
 *
 * Run: node __tests__/busy-agent.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');

const home = fs.mkdtempSync(path.join(os.tmpdir(), 'ubi-busy-'));
process.env.USERPROFILE = home;
process.env.HOME = home;
process.env.AGENT_VERSION = process.env.AGENT_VERSION || '0.0.0-test';
process.env.AGENT_LARGE_FILE_FIRST_REPLY_MS = '50';

const cfgDir = path.join(home, '.universal-bi');
fs.mkdirSync(cfgDir, { recursive: true });
const API_KEY = 'busy-test-key';
fs.writeFileSync(path.join(cfgDir, 'config.json'), JSON.stringify({
  platformUrl: 'http://127.0.0.1:1', apiKey: API_KEY, watchFolders: [], stabilityThreshold: 2000,
  maxFileSize: 4 * 1024 * 1024, maxRetries: 3, retryBaseDelay: 1000, heartbeatInterval: 60000,
}));

const big = path.join(home, 'big.csv');
const small = path.join(home, 'small.csv');
const write = (file, rows) => {
  const out = ['transaction_date,region,customer_id,quantity'];
  for (let i = 0; i < rows; i++) out.push(`2024-01-${String(1 + (i % 28)).padStart(2, '0')},R${i % 3},${100 + (i % 9000)},${(i % 7) + 1}`);
  fs.writeFileSync(file, out.join('\n') + '\n');
};
write(big, 1_500_000);
write(small, 20_000);

const state = require('../dist/state.js');
fs.writeFileSync(path.join(cfgDir, 'state.json'), JSON.stringify({
  files: {
    [state.canonicalPathKey(big)]: { connectionId: 'c-big', hash: '', lastSynced: new Date().toISOString() },
    [state.canonicalPathKey(small)]: { connectionId: 'c-small', hash: '', lastSynced: new Date().toISOString() },
  },
}));

const qs = require('../dist/query-server.js');
const engine = require('../dist/duckdb-engine.js');
const lfc = require('../dist/large-file-check.js');
const { buildValueProfile } = require('../dist/integrity/value-profile.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };

const port = 40000 + Math.floor(Math.random() * 20000);
const ask = async (body) => {
  const t0 = Date.now();
  const res = await fetch(`http://127.0.0.1:${port}/query`, {
    method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${API_KEY}` }, body: JSON.stringify(body),
  });
  const json = await res.json().catch(() => null);
  return { status: res.status, ms: Date.now() - t0, json };
};

(async () => {
  console.log('busy-agent:');
  await qs.startQueryServer(port);
  // Count the hashes of the big file: a refusal from its size must not read it.
  const realHash = state.computeFileHash;
  let bigHashes = 0;
  state.computeFileHash = (fp) => { if (path.resolve(fp).toLowerCase() === path.resolve(big).toLowerCase()) bigHashes++; return realHash(fp); };
  const realRun = engine.runSpecWithCounters;
  engine.runSpecWithCounters = async () => ({ rows: [{ a: 1 }], counters: { totalSourceRows: 0, filteredRows: 0, nullMeasureRows: 0, dirtyCastCount: 0, groupBlankNullRows: 0 } });
  const profiles = {
    transaction_date: buildValueProfile(['2024-01-01', '2024-01-15', '2024-01-28']),
    region: buildValueProfile(['R0', 'R1', 'R2']),
    customer_id: buildValueProfile([100, 4000, 9099]),
    quantity: buildValueProfile([1, 2, 3, 4, 5, 6, 7]),
  };
  try {
    lfc._resetLargeFileChecks();
    // Two checks of the big file, as on prod: two question shapes.
    const specA = { contractVersion: 2, groupBy: ['region'], aggregations: [{ type: 'sum', column: 'quantity', alias: 'a' }] };
    const specB = { contractVersion: 2, groupBy: ['transaction_date'], aggregations: [{ type: 'sum', column: 'quantity', alias: 'b' }] };
    await lfc.selfVerifyLargeFile(specA, profiles, big);
    await lfc.selfVerifyLargeFile(specB, profiles, big);
    let p;
    for (let i = 0; i < 200; i++) { p = await lfc.selfVerifyLargeFile(specA, profiles, big); if (p.progress.rowsChecked > 0) break; await new Promise((r) => setTimeout(r, 10)); }
    assert.ok(p.pending && p.progress.rowsChecked > 0, 'the checks are reading the file');

    // The event loop's turns while the checks run.
    const lags = [];
    let measuring = true;
    (async () => { while (measuring) { const t = Date.now(); await new Promise((r) => setTimeout(r, 0)); lags.push(Date.now() - t); } })();

    const bigRead = await ask({ connectionId: 'c-big', columns: ['quantity'], limit: 100000, offset: 0 });
    assert.strictEqual(bigRead.status, 413, JSON.stringify(bigRead.json));
    assert.strictEqual(bigHashes, 0, 'refused from its size: the file was not read to hash it');
    const during = await lfc.selfVerifyLargeFile(specA, profiles, big);
    assert.strictEqual(during.pending, true, 'the checks were still running when the refusal came');
    ok(`a raw read of a file over the line is refused at once while two checks run (${bigRead.ms} ms, the file not read)`);

    const smallRead = await ask({ connectionId: 'c-small', columns: ['region', 'quantity'], limit: 100000, offset: 0 });
    assert.strictEqual(smallRead.status, 200, JSON.stringify(smallRead.json).slice(0, 200));
    assert.strictEqual(smallRead.json.data.length, 20000);
    assert.ok(smallRead.ms < 15000, `${smallRead.ms} ms`);
    ok(`a raw read of a file under the line gets its rows while the checks run (${smallRead.ms} ms)`);

    await new Promise((r) => setTimeout(r, 1500));
    measuring = false;
    lags.sort((a, b) => a - b);
    const p99 = lags[Math.floor(lags.length * 0.99)] || 0;
    const max = lags[lags.length - 1] || 0;
    assert.ok(lags.length > 20, `the event loop turned ${lags.length} times`);
    assert.ok(p99 < 250, `p99 turn ${p99} ms`);
    ok(`the event loop keeps turning while the checks run (${lags.length} turns, p99 ${p99} ms, max ${max} ms)`);

    for (let i = 0; i < 3000; i++) { p = await lfc.selfVerifyLargeFile(specA, profiles, big); if (!p.pending) break; await new Promise((r) => setTimeout(r, 20)); }
    assert.strictEqual(p.checked, true, 'the check itself still ends with a verdict');
    assert.strictEqual(p.progress.rowsChecked, 1_500_000);
    ok('the checks still read every row and end with a verdict');
  } finally {
    engine.runSpecWithCounters = realRun;
    state.computeFileHash = realHash;
    lfc._resetLargeFileChecks();
    await qs.stopQueryServer();
  }
  console.log(`\n${pass} passed`);
  process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
