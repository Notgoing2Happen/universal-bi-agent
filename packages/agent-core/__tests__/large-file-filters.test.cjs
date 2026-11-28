/**
 * A filtered question on a big file (2026-11-28). The large-file check's reference total applied no filter, so it never
 * equalled DuckDB's filtered total ("units sold in January 2024" over 10,000,000 rows was declined after the full check).
 * And the agent read a date-time with no zone in its own machine's zone, where the platform's server reads it in UTC.
 *
 *   1. parseDateLikeUtcServer reads a date as a UTC server does, on a machine in another zone.
 *   2. applyFilters keeps exactly the rows of a date range that the platform keeps (orderedCompare, UTC).
 *   3. The large-file check applies the question's filters to its reference total, after the realigner: a filtered
 *      question verifies against DuckDB's filtered total, and is not checked without the filter function.
 *
 * Run: node __tests__/large-file-filters.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');

const home = fs.mkdtempSync(path.join(os.tmpdir(), 'ubi-filters-'));
process.env.USERPROFILE = home;
process.env.HOME = home;
process.env.AGENT_LARGE_FILE_FIRST_REPLY_MS = '50';
// The machine is in Central time, as the owner's is; the platform's server is in UTC.
process.env.TZ = 'America/Chicago';

const qs = require('../dist/query-server.js');
const engine = require('../dist/duckdb-engine.js');
const lfc = require('../dist/large-file-check.js');
const { buildValueProfile } = require('../dist/integrity/value-profile.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };

(async () => {
  console.log('large-file-filters:');
  assert.notStrictEqual(new Date('2024-01-31T23:59:59.999').getTime(), Date.parse('2024-01-31T23:59:59.999Z'), 'the test runs in a zone other than UTC');

  // ── 1. Dates read as the UTC server reads them ────────────────────────────────
  {
    const u = qs.parseDateLikeUtcServer;
    assert.strictEqual(u('2024-01-31T23:59:59.999'), Date.parse('2024-01-31T23:59:59.999Z'), 'a date-time with no zone is UTC');
    assert.strictEqual(u('2024-01-31'), Date.parse('2024-01-31'), 'a date alone is UTC everywhere already');
    assert.strictEqual(u('2024-01-31T10:00:00Z'), Date.parse('2024-01-31T10:00:00Z'));
    assert.strictEqual(u('2024-01-31T10:00:00+02:00'), Date.parse('2024-01-31T10:00:00+02:00'));
    assert.ok(Number.isNaN(u('not a date')));
    ok('a date-time with no zone reads as UTC, as on the platform\'s server; zoned values are unchanged');
  }

  // ── 2. A date range keeps the platform's rows ─────────────────────────────────
  {
    const rows = ['2023-12-31', '2024-01-01', '2024-01-15', '2024-01-31', '2024-02-01'].map((d) => ({ transaction_date: d, quantity: 1 }));
    const filters = [
      { column: 'transaction_date', operator: 'gte', value: '2024-01-01T00:00:00.000' },
      { column: 'transaction_date', operator: 'lte', value: '2024-01-31T23:59:59.999' },
    ];
    const kept = qs.applyFilters(rows, filters).map((r) => r.transaction_date);
    assert.deepStrictEqual(kept, ['2024-01-01', '2024-01-15', '2024-01-31'], 'January exactly: ' + kept.join(', '));
    ok('a January date range keeps January 1 to 31, as the platform does, on a machine in Central time');
  }

  // ── 3. The check applies the filters to its reference total ──────────────────
  {
    const f = path.join(home, 'sales.csv');
    const lines = ['transaction_date,region,quantity'];
    let janTotal = 0;
    for (let i = 0; i < 6000; i++) {
      const day = 1 + (i % 59); // Jan 1 .. Feb 28
      const date = day <= 31 ? `2024-01-${String(day).padStart(2, '0')}` : `2024-02-${String(day - 31).padStart(2, '0')}`;
      const q = (i % 7) + 1;
      if (day <= 31) janTotal += q;
      lines.push(`${date},R${i % 3},${q}`);
    }
    fs.writeFileSync(f, lines.join('\n') + '\n');
    const spec = {
      contractVersion: 2, groupBy: [], aggregations: [{ type: 'sum', column: 'quantity', alias: 'q' }],
      filters: [
        { column: 'transaction_date', operator: 'gte', value: '2024-01-01T00:00:00.000' },
        { column: 'transaction_date', operator: 'lte', value: '2024-01-31T23:59:59.999' },
      ],
    };
    const profiles = {
      transaction_date: buildValueProfile(['2024-01-01', '2024-01-15', '2024-02-03']),
      region: buildValueProfile(['R0', 'R1', 'R2']),
      quantity: buildValueProfile([1, 2, 3, 4, 5, 6, 7]),
    };
    const realRun = engine.runSpecWithCounters;
    engine.runSpecWithCounters = async () => ({ rows: [{ q: janTotal }], counters: { totalSourceRows: 6000, filteredRows: 3000, nullMeasureRows: 0, dirtyCastCount: 0, groupBlankNullRows: 0 } });
    try {
      lfc._resetLargeFileChecks();
      const withFilters = { applyFilters: (rows, fl) => qs.applyFilters(rows, fl) };
      let r;
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f, withFilters); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, true, JSON.stringify(r.progress));
      assert.strictEqual(r.jsMatch, true, 'the reference total over the filtered rows equals DuckDB\'s filtered total');
      assert.strictEqual(r.aggregateSelfVerified, true);
      assert.strictEqual(r.progress.rowsChecked, 6000, 'every row still checked by the realigner');
      ok('a filtered question verifies: the reference total applies the filters, the realigner reads every row');

      // DuckDB's January total off by one: never verifies.
      lfc._resetLargeFileChecks();
      engine.runSpecWithCounters = async () => ({ rows: [{ q: janTotal + 1 }], counters: { totalSourceRows: 6000, filteredRows: 3000, nullMeasureRows: 0, dirtyCastCount: 0, groupBlankNullRows: 0 } });
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f, withFilters); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, true);
      assert.strictEqual(r.jsMatch, false);
      ok('a filtered total that differs from the platform\'s reading never verifies');

      // Without the filter function a filtered question is not checked (never compared against an unfiltered total).
      lfc._resetLargeFileChecks();
      for (let i = 0; i < 200; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f); if (!r.pending) break; await new Promise((x) => setTimeout(x, 20)); }
      assert.strictEqual(r.checked, false);
      assert.strictEqual(r.progress.ended, 'error');
      ok('without the filter function a filtered question is not checked');
    } finally {
      engine.runSpecWithCounters = realRun;
      lfc._resetLargeFileChecks();
    }
  }

  console.log(`\n${pass} passed`);
})().catch((e) => { console.error(e); process.exit(1); });
