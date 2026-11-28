/**
 * Large files (2026-11-28): a file of any size registers, nothing loads a file whole that the agent's memory cannot
 * hold, and the self-verify check of a file the DuckDB engine does not hold streams the file itself.
 *
 *   1. loadWholeLimit is the SMALLER of maxFileSize and what the heap can hold, so raising the setting can no longer
 *      make the agent load a file it cannot hold (a 628 MB CSV loaded whole killed the sidecar).
 *   2. readHeadText reads only the head, cut at a line break.
 *   3. uploadFile registers a CSV far over maxFileSize without reading it whole (it used to refuse it, and a CSV over
 *      ~512 MB failed whatever the setting said, as one string of the whole file).
 *   4. The large-file check: pending first, then a verdict kept for the same (file version, shape, profiles); a shifted
 *      row, a reference-aggregate mismatch, a dirty cast or a changed file never verifies.
 *
 * Run: node __tests__/large-files.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const http = require('http');

// The agent's state and config live under the home folder: point it at a temporary one BEFORE loading any module.
const home = fs.mkdtempSync(path.join(os.tmpdir(), 'ubi-large-files-'));
process.env.USERPROFILE = home;
process.env.HOME = home;
// A reply waits this long for DuckDB's total before it says the check is running (20 s in use).
process.env.AGENT_LARGE_FILE_FIRST_REPLY_MS = '50';

const { loadWholeLimit, heapSafeLoadBytes, describeLoadWholeLimit } = require('../dist/load-limit.js');
const uploader = require('../dist/uploader.js');
const engine = require('../dist/duckdb-engine.js');
const lfc = require('../dist/large-file-check.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };

(async () => {
  console.log('large-files:');

  // ── 1. The load-whole line ────────────────────────────────────────────────────
  {
    const heap = heapSafeLoadBytes();
    assert.ok(heap > 0);
    assert.strictEqual(loadWholeLimit(10 * 1024 * 1024 * 1024), heap, 'a raised setting is capped at what memory holds');
    assert.strictEqual(loadWholeLimit(1024), 1024, 'a setting under the memory line is kept');
    assert.strictEqual(loadWholeLimit(undefined), Math.min(50 * 1024 * 1024, heap), 'no setting: 50 MB, or less');
    process.env.AGENT_LOAD_WHOLE_MEMORY_FACTOR = '1000000';
    assert.ok(heapSafeLoadBytes() < heap, 'the factor sets the memory line');
    delete process.env.AGENT_LOAD_WHOLE_MEMORY_FACTOR;
    assert.ok(/memory/.test(describeLoadWholeLimit(10 * 1024 * 1024 * 1024)), 'says memory set the line');
    ok('the load-whole line is the smaller of maxFileSize and what the heap can hold');
  }

  // ── 2. The head of a file ─────────────────────────────────────────────────────
  {
    const f = path.join(home, 'head.csv');
    const lines = ['a,b'];
    for (let i = 0; i < 1000; i++) lines.push(`${i},value-${i}`);
    fs.writeFileSync(f, lines.join('\n') + '\n');
    const head = uploader.readHeadText(f, 100);
    assert.ok(head.length <= 100 && head.endsWith('\n'), 'cut at a line break: ' + JSON.stringify(head.slice(-20)));
    for (const l of head.split('\n').filter(Boolean)) assert.ok(lines.includes(l), 'no partial line: ' + l);
    assert.strictEqual(uploader.readHeadText(f, 10 * 1024 * 1024), fs.readFileSync(f, 'utf-8'), 'a small file whole');
    ok('readHeadText reads the head only, cut at a line break');
  }

  // ── 3. Registration of a CSV far over maxFileSize, never read whole ──────────
  {
    const f = path.join(home, 'big.csv');
    const out = fs.createWriteStream(f);
    out.write('id,region,amount\n');
    for (let i = 0; i < 50000; i++) out.write(`${i},R${i % 7},${(i % 100) + 0.5}\n`);
    await new Promise((r) => out.end(r));
    const size = fs.statSync(f).size;
    let syncBody = null;
    const server = http.createServer((req, res) => {
      let body = '';
      req.on('data', (c) => { body += c; });
      req.on('end', () => {
        if (req.url === '/api/agent/sync') {
          syncBody = JSON.parse(body);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ connectionId: 'conn-1', isNew: true }));
        } else { res.writeHead(404); res.end('{}'); }
      });
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    const platformUrl = `http://127.0.0.1:${server.address().port}`;
    // Any whole read of this file fails the test.
    const realRead = fs.readFileSync;
    fs.readFileSync = function (p, ...rest) {
      if (typeof p === 'string' && path.resolve(p) === path.resolve(f)) throw new Error('read whole: ' + p);
      return realRead.call(this, p, ...rest);
    };
    try {
      const r = await uploader.uploadFile(f, { platformUrl, apiKey: 'k', maxFileSize: 1024, maxRetries: 0, retryBaseDelay: 1 });
      assert.ok(r.success, 'registered: ' + JSON.stringify(r));
      assert.strictEqual(r.connectionId, 'conn-1');
      assert.ok(size > 1024 * 100, 'the file is far over the 1 KB setting');
      assert.strictEqual(syncBody.rowCount, 50000, 'every row counted by the stream');
      assert.deepStrictEqual(syncBody.columns.map((c) => c.name), ['id', 'region', 'amount']);
    } finally {
      fs.readFileSync = realRead;
      server.close();
    }
    ok('a CSV 300x over maxFileSize registers from its head and a streamed hash, never read whole');
  }

  // ── 4. The large-file check ───────────────────────────────────────────────────
  {
    const f = path.join(home, 'sales.csv');
    const rows = ['Region,Amount'];
    for (let i = 0; i < 12000; i++) rows.push(`${['North', 'South', 'East'][i % 3]},${(i % 10) + 1}`);
    fs.writeFileSync(f, rows.join('\n') + '\n');
    // The true totals, as production's parse reads them (names normalized: Region → region).
    const truth = { North: 0, South: 0, East: 0 };
    for (let i = 0; i < 12000; i++) truth[['North', 'South', 'East'][i % 3]] += (i % 10) + 1;
    const spec = { contractVersion: 2, groupBy: ['region'], aggregations: [{ type: 'sum', column: 'amount', alias: 'total' }] };
    const profiles = {
      region: engine.__profileForTest ? undefined : undefined,
    };
    // Profiles built the way the platform builds them: from sample values.
    const { buildValueProfile } = require('../dist/integrity/value-profile.js');
    profiles.region = buildValueProfile(['North', 'South', 'East', 'North', 'South', 'East']);
    profiles.amount = buildValueProfile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

    // DuckDB's part (an engine call) is stood in for; what is under test is the stream, the legs and the keeping.
    const realRun = engine.runSpecWithCounters;
    let duckRows = Object.entries(truth).map(([region, total]) => ({ region, total }));
    let dirty = 0;
    let duckCalls = 0;
    engine.runSpecWithCounters = async () => {
      duckCalls++;
      return { rows: duckRows, counters: { totalSourceRows: 12000, filteredRows: 12000, nullMeasureRows: 0, dirtyCastCount: dirty, groupBlankNullRows: 0 } };
    };
    try {
      assert.strictEqual(lfc.engineHoldsFile(300 * 1024 * 1024), false, 'over 256 MB the engine does not hold a file');
      assert.strictEqual(lfc.engineHoldsFile(100), true);
      assert.ok(lfc.fileStreamCheckable('x.csv') && lfc.fileStreamCheckable('x.TSV') && !lfc.fileStreamCheckable('x.json'));
      const MB = 1024 * 1024;
      assert.strictEqual(lfc.usesFileStreamCheck('a.csv', 300 * MB, 50 * MB), true, 'not held by the engine');
      assert.strictEqual(lfc.usesFileStreamCheck('a.csv', 120 * MB, 50 * MB), true, 'held, but over the load-whole line');
      assert.strictEqual(lfc.usesFileStreamCheck('a.csv', 10 * MB, 50 * MB), false, 'a small file keeps the warm-table check');
      assert.strictEqual(lfc.usesFileStreamCheck('a.json', 300 * MB, 50 * MB), false, 'JSON is not streamed by this check');

      lfc._resetLargeFileChecks();
      const first = await lfc.selfVerifyLargeFile(spec, profiles, f);
      assert.strictEqual(first.pending, true, 'the first ask starts the check');
      assert.strictEqual(first.checked, false);
      assert.ok(Array.isArray(first.rows) && first.rows.length === 3, 'a pending reply carries the DuckDB rows, unverified');
      // Let the check finish, then ask again.
      let done;
      for (let i = 0; i < 200; i++) {
        done = await lfc.selfVerifyLargeFile(spec, profiles, f);
        if (!done.pending) break;
        await new Promise((r) => setTimeout(r, 20));
      }
      assert.strictEqual(done.pending, false);
      assert.strictEqual(done.checked, true, 'checked: ' + JSON.stringify(done.progress));
      assert.strictEqual(done.realignmentClean, true);
      assert.strictEqual(done.jsMatch, true, 'the reference aggregate over production rows matches');
      assert.strictEqual(done.aggregateSelfVerified, true);
      assert.strictEqual(done.progress.rowsChecked, 12000, 'every row checked');
      assert.strictEqual(duckCalls, 1, 'DuckDB asked once; later asks reuse the kept rows');
      ok('pending first, then a kept verdict: every row streamed through production\'s parse, the legs pass');

      // A different answer from DuckDB (a total off by one) never verifies.
      lfc._resetLargeFileChecks();
      duckRows = Object.entries(truth).map(([region, total]) => ({ region, total: region === 'East' ? total + 1 : total }));
      let r;
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, true);
      assert.strictEqual(r.jsMatch, false, 'a mismatch is found');
      assert.strictEqual(r.aggregateSelfVerified, false);
      ok('a DuckDB total that differs from production\'s reading never verifies');

      // A dirty cast never verifies.
      lfc._resetLargeFileChecks();
      duckRows = Object.entries(truth).map(([region, total]) => ({ region, total }));
      dirty = 2;
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, true);
      assert.strictEqual(r.aggregateSelfVerified, false, 'dirty casts decline');
      dirty = 0;
      ok('a value production cannot cast never verifies');

      // A shifted row (the amount in the region column, a region in the amount column) never verifies, even when
      // DuckDB's totals equal production's unrepaired reading of the file: only the realigner (Leg 3) can decline it.
      const g = path.join(home, 'shifted.csv');
      const shifted = rows.slice();
      shifted[500] = '7,North'; // data row 499: South, 10
      fs.writeFileSync(g, shifted.join('\n') + '\n');
      const unrepaired = { ...truth, South: truth.South - 10 };
      duckRows = [...Object.entries(unrepaired).map(([region, total]) => ({ region, total })), { region: '7', total: 0 }];
      lfc._resetLargeFileChecks();
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, g); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, true);
      assert.strictEqual(r.jsMatch, true, 'the totals agree, so only the realigner can decline');
      assert.strictEqual(r.realignmentClean, false, 'the realigner finds the row: ' + JSON.stringify(r.realignSummary));
      assert.ok(!(r.realignmentClean && r.aggregateSelfVerified), 'a shifted row declines');
      duckRows = Object.entries(truth).map(([region, total]) => ({ region, total }));
      ok('a shifted row never verifies, even with matching totals');

      // A kept verdict answers only for its file version: a changed file starts a new check.
      lfc._resetLargeFileChecks();
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, true);
      fs.appendFileSync(f, 'North,5\n');
      const later = new Date(Date.now() + 5000);
      fs.utimesSync(f, later, later);
      const after = await lfc.selfVerifyLargeFile(spec, profiles, f);
      assert.strictEqual(after.pending, true, 'a changed file is checked again, not answered from the old verdict');
      ok('a verdict answers only for the file version it read');

      // DuckDB slower than the first reply's wait: the reply says the check is running, with no rows; later, the verdict.
      lfc._resetLargeFileChecks();
      // The file as it is now: the step above added a row (North, 5).
      const nowTruth = { ...truth, North: truth.North + 5 };
      engine.runSpecWithCounters = async () => {
        await new Promise((x) => setTimeout(x, 300));
        return { rows: Object.entries(nowTruth).map(([region, total]) => ({ region, total })), counters: { totalSourceRows: 12001, filteredRows: 12001, nullMeasureRows: 0, dirtyCastCount: 0, groupBlankNullRows: 0 } };
      };
      const slow = await lfc.selfVerifyLargeFile(spec, profiles, f);
      assert.strictEqual(slow.pending, true);
      assert.strictEqual(slow.rows, null, 'no rows yet: the reply is sent as not aggregated (query-server.ts)');
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, true);
      assert.strictEqual(r.aggregateSelfVerified, true);
      assert.ok(Array.isArray(r.rows) && r.rows.length === 3);
      ok('DuckDB slower than the first reply: "checking" with no rows, then the verdict with them');
      assert.ok(lfc.duckTimeoutMs(628 * 1024 * 1024) > 10_000 && lfc.duckTimeoutMs(1000) === 10_000, 'DuckDB gets time in proportion to the file');

      // Another shape is another check.
      lfc._resetLargeFileChecks();
      const a1 = await lfc.selfVerifyLargeFile(spec, profiles, g);
      const spec2 = { ...spec, aggregations: [{ type: 'count', column: '*', alias: 'n' }] };
      const a2 = await lfc.selfVerifyLargeFile(spec2, profiles, g);
      assert.strictEqual(a1.pending, true);
      assert.strictEqual(a2.pending, true);
      ok('each question shape gets its own check');
    } finally {
      engine.runSpecWithCounters = realRun;
      lfc._resetLargeFileChecks();
    }
  }

  console.log(`\n${pass} passed`);
})().catch((e) => { console.error(e); process.exit(1); });
