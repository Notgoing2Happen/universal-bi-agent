/**
 * Whole-file loads within the heap (2026-11-28). The sidecar died twice while the platform read four 22-30 MB files
 * (150,000-1,000,000 rows) at once: each was under the load-whole line, but loads in flight were not counted at all,
 * and a parse peaks far above what its rows then hold (a 29 MB CSV peaked at 296 MB; its rows then held 117 MB).
 *
 *   1. estimateBytes does not under-count what parsed rows hold (the cache's byte cap is safe); a PARSE peaks higher.
 *   2. A load reserves its memory first: when reservations and cached rows would pass the budget, cached files are let
 *      go, then the load waits for another to finish; a load with nothing else reserved always goes ahead.
 *   3. An engine reply over the reply budget is not read whole: the call is an engine miss, never an out-of-memory.
 *
 * Run: node __tests__/load-memory.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const http = require('http');

const home = fs.mkdtempSync(path.join(os.tmpdir(), 'ubi-load-memory-'));
process.env.USERPROFILE = home;
process.env.HOME = home;
// A small budget, so the test exercises waiting with small files: 1 MB of file reserves 20 MB.
process.env.AGENT_LOAD_RESERVE_FACTOR = '20';  // the test's own factor: files sized against it below

const fc = require('../dist/file-cache.js');
const engine = require('../dist/duckdb-engine.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };

(async () => {
  console.log('load-memory:');

  // ── 1. The estimate does not under-count what parsed rows hold ───────────────
  {
    if (global.gc) {
      global.gc();
      const before = process.memoryUsage().heapUsed;
      const held = [];
      for (let i = 0; i < 200000; i++) held.push({ customer_id: 100000 + i, loyalty_tier: 'Silver' + (i % 3), credit_limit: 25000 + i * 1.5, signup_date: '2024-05-' + String(1 + (i % 28)).padStart(2, '0') });
      global.gc();
      const used = process.memoryUsage().heapUsed - before;
      const est = fc.estimateBytes(held);
      assert.ok(est >= used, `the estimate (${est}) is not under what the rows hold (${used})`);
      held.length = 0;
      ok('estimateBytes does not under-count what parsed rows hold (measured with the heap)');
    } else {
      console.log('  - estimate check skipped: run with --expose-gc');
    }
  }

  // ── 2. Reservations ───────────────────────────────────────────────────────────
  {
    fc.__fileCacheClear();
    const budget = fc.__loadMemory().budget;
    // Files sized so that one load reserves just over half the budget: two cannot run at once.
    const fileBytes = Math.ceil((budget * 0.55) / 20);
    const files = [];
    for (let i = 0; i < 3; i++) {
      const f = path.join(home, `f${i}.csv`);
      fs.writeFileSync(f, 'a\n' + 'x'.repeat(Math.max(0, fileBytes - 2)));
      files.push(f);
    }
    let running = 0;
    let maxRunning = 0;
    const loader = async () => {
      running++;
      maxRunning = Math.max(maxRunning, running);
      await new Promise((r) => setTimeout(r, 60));
      running--;
      return [{ a: 1 }];
    };
    await Promise.all(files.map((f) => fc.getOrLoadParsedRows(f, loader)));
    assert.strictEqual(maxRunning, 1, 'loads that would pass the budget together run one at a time');
    assert.strictEqual(fc.__loadMemory().reserved, 0, 'every reservation is released');
    ok('loads that would together pass the heap budget wait for each other; reservations are released');

    // A load whose loader throws (a file over the load-whole line: FileTooLargeError) is refused to its caller and leaves
    // NO unhandled rejection: one used to end the sidecar a moment after every 413 (2026-11-28).
    fc.__fileCacheClear();
    const stray = [];
    const onStray = (r) => stray.push(r);
    process.on('unhandledRejection', onStray);
    try {
      await assert.rejects(fc.getOrLoadParsedRows(files[0], async () => { throw new Error('File too large'); }), /File too large/);
      await new Promise((r) => setTimeout(r, 50));
    } finally {
      process.off('unhandledRejection', onStray);
    }
    assert.strictEqual(stray.length, 0, 'no unhandled rejection: ' + String(stray[0]));
    assert.strictEqual(fc.__loadMemory().reserved, 0);
    ok('a load that fails is refused to its caller, releases its reservation, and leaves no unhandled rejection');

    // Small files load together.
    fc.__fileCacheClear();
    const small = [];
    for (let i = 0; i < 3; i++) { const f = path.join(home, `s${i}.csv`); fs.writeFileSync(f, 'a\n1\n'); small.push(f); }
    running = 0; maxRunning = 0;
    await Promise.all(small.map((f) => fc.getOrLoadParsedRows(f, loader)));
    assert.ok(maxRunning >= 2, 'small loads are not held up');
    ok('small loads run together as before');
  }

  // ── 3. The engine reply budget ────────────────────────────────────────────────
  {
    const big = JSON.stringify({ rows: Array.from({ length: 20000 }, (_, i) => ({ k: 'key-' + i, v: i })) });
    const server = http.createServer((req, res) => {
      req.resume();
      req.on('end', () => { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(big); });
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    process.env.AGENT_DUCKDB_RPC_PORT = String(server.address().port);
    try {
      process.env.AGENT_ENGINE_REPLY_MAX_BYTES = String(big.length * 10);
      const fine = await engine.runViaRustEngine('SELECT 1', '', 5000);
      assert.ok(Array.isArray(fine) && fine.length === 20000, 'a reply under the budget is read');
      process.env.AGENT_ENGINE_REPLY_MAX_BYTES = String(Math.floor(big.length / 4));
      const cut = await engine.runViaRustEngine('SELECT 1', '', 5000);
      assert.strictEqual(cut, null, 'a reply over the budget is an engine miss');
    } finally {
      delete process.env.AGENT_ENGINE_REPLY_MAX_BYTES;
      delete process.env.AGENT_DUCKDB_RPC_PORT;
      server.close();
    }
    assert.ok(engine.engineReplyBudgetBytes() >= 16 * 1024 * 1024);
    ok('an engine reply over what the heap can hold parsed is not read: an engine miss, not an out-of-memory');
  }

  console.log(`\n${pass} passed`);
})().catch((e) => { console.error(e); process.exit(1); });
