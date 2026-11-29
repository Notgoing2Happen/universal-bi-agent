/**
 * Reference figures for a big file (2026-11-29, src/file-reference.ts).
 *
 * The first pass over a big file keeps figures from which later questions' reference totals follow, so a later question is
 * answered by DuckDB at once and checked against them, with no second pass over the file.
 *
 *   1. For random rows (numbers, text, blanks, placeholders, nulls, booleans, dates) and random questions, every total the
 *      figures give equals the reference accumulator's (makeJsAggAccumulator) over the rows the read server's own filter
 *      (applyFilters) keeps; and the figures give totals for every kind of question they are meant to answer.
 *   2. A question outside what the figures answer (two group-by columns, filters on two columns, a date grouping, a
 *      distinct count by group or under a filter) gets null, and a column past a bound keeps no figures.
 *   3. typedCountDirty counts exactly the values that are not plain numbers, dates or booleans.
 *   4. In the large-file check: the first question starts one pass; a second question the figures answer waits for that
 *      pass and is then answered from the figures at once (no second pass); a question they do not answer gets its own pass;
 *      a typed count passes only with no placeholder in its column; a file changed since the pass is not answered from them.
 *
 * Run: node __tests__/file-reference.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');

const home = fs.mkdtempSync(path.join(os.tmpdir(), 'ubi-file-reference-'));
process.env.USERPROFILE = home;
process.env.HOME = home;
process.env.AGENT_LARGE_FILE_FIRST_REPLY_MS = '50';
// Small bounds, so the test reaches them: 50 groups a column, 4 grouped columns of 3 number columns, 2,500 distinct values.
process.env.AGENT_REFERENCE_GROUP_CAP = '50';
process.env.AGENT_REFERENCE_WORK_CAP = '12';
process.env.AGENT_REFERENCE_DISTINCT_TOTAL_CAP = '2500';

const qs = require('../dist/query-server.js');
const engine = require('../dist/duckdb-engine.js');
const lfc = require('../dist/large-file-check.js');
const fr = require('../dist/file-reference.js');
const { buildValueProfile } = require('../dist/integrity/value-profile.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };

// A seeded generator, so a failure can be run again.
function mulberry32(seed) {
  return () => { seed |= 0; seed = (seed + 0x6D2B79F5) | 0; let t = Math.imul(seed ^ (seed >>> 15), 1 | seed); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };
}
const COLS = ['b', 'd', 'g', 'id', 'n', 'x'];
const PROFILES = { g: { primaryType: 'string' }, n: { primaryType: 'integer' }, x: { primaryType: 'number' }, d: { primaryType: 'date' }, b: { primaryType: 'boolean' }, id: { primaryType: 'integer' } };

function makeRows(count, rnd) {
  const pick = (a) => a[Math.floor(rnd() * a.length)];
  const rows = [];
  for (let i = 0; i < count; i++) {
    const p = () => rnd();
    const day = 1 + Math.floor(rnd() * 40);
    const date = day <= 28 ? `2024-01-${String(day).padStart(2, '0')}` : `2024-02-${String(day - 28).padStart(2, '0')}`;
    rows.push({
      g: ((r) => (r < 0.05 ? '' : r < 0.07 ? null : pick(['A', 'B', 'C', 'D', 'E', 'apple', 'Banana'])))(p()),
      n: ((r) => (r < 0.04 ? '' : r < 0.06 ? 'n/a' : r < 0.07 ? undefined : r < 0.08 ? -0 : 1 + Math.floor(rnd() * 20)))(p()),
      x: ((r) => (r < 0.05 ? '' : r < 0.06 ? '12.5' : r < 0.07 ? 'Infinity' : Math.round(rnd() * 1000000) / 100))(p()),
      d: ((r) => (r < 0.04 ? '' : r < 0.05 ? '2024-02-30' : r < 0.06 ? 'unknown' : date))(p()),
      b: ((r) => (r < 0.05 ? '' : r < 0.07 ? 'yes' : r < 0.08 ? 'true' : rnd() < 0.5))(p()),
      id: ((r) => (r < 0.03 ? '' : i + 1))(p()),
    });
  }
  return rows;
}

function randomSpec(rnd, rows) {
  const pick = (a) => a[Math.floor(rnd() * a.length)];
  const groupBy = rnd() < 0.4 ? [] : [pick(COLS)];
  const filters = [];
  if (rnd() < 0.55) {
    const col = groupBy.length && rnd() < 0.8 ? groupBy[0] : pick(COLS);
    const k = rnd() < 0.7 ? 1 : 2;
    for (let i = 0; i < k; i++) {
      const op = pick(['equals', 'notEquals', 'contains', 'notContains', 'startsWith', 'endsWith', 'gt', 'lt', 'gte', 'lte', 'set', 'notSet']);
      const sample = () => { const v = rows[Math.floor(rnd() * rows.length)][col]; return v == null ? 'A' : typeof v === 'boolean' ? String(v) : v; };
      if (op === 'set' || op === 'notSet') filters.push({ column: col, operator: op });
      else if (rnd() < 0.3 && !['gt', 'lt', 'gte', 'lte'].includes(op)) filters.push({ column: col, operator: op, values: [sample(), sample()] });
      else filters.push({ column: col, operator: op, value: sample() });
    }
  }
  const aggregations = [];
  const na = 1 + Math.floor(rnd() * 3);
  for (let i = 0; i < na; i++) {
    const t = pick(['count*', 'count', 'countd', 'sum', 'avg', 'min', 'max']);
    const c = pick(COLS);
    if (t === 'count*') aggregations.push({ type: 'count', column: '*', alias: `a${i}` });
    else if (t === 'countd') aggregations.push({ type: 'count', column: c, distinct: true, alias: `a${i}` });
    else aggregations.push({ type: t, column: c, alias: `a${i}` });
  }
  return { contractVersion: 2, groupBy, aggregations, filters };
}

function expectedOf(spec, rows) {
  const kept = spec.filters && spec.filters.length ? qs.applyFilters(rows, spec.filters) : rows;
  const acc = engine.makeJsAggAccumulator(spec);
  acc.accumulate(kept);
  return acc.finalize();
}

/** Same rows, same groups, same values: counts exactly, sums and averages to the last few digits of the addition order. */
function sameRows(a, b, spec) {
  if (a.length !== b.length) return `rows ${a.length} vs ${b.length}`;
  const key = (r) => spec.groupBy.map((c) => (r[c] == null ? '' : String(r[c]))).join('\u0001');
  const m = new Map(b.map((r) => [key(r), r]));
  for (const ra of a) {
    const rb = m.get(key(ra));
    if (!rb) return `no group ${key(ra)}`;
    for (const ag of spec.aggregations) {
      const x = ra[ag.alias]; const y = rb[ag.alias];
      if (x === null || y === null) { if (x !== y) return `${ag.alias}: ${x} vs ${y}`; continue; }
      if (typeof x !== typeof y) return `${ag.alias}: ${typeof x} vs ${typeof y}`;
      const exact = ag.type === 'count' || ag.type === 'min' || ag.type === 'max';
      if (exact ? x !== y : Math.abs(x - y) > 1e-9 * Math.max(1, Math.abs(y))) return `${ag.alias} (${ag.type} ${ag.column}): ${x} vs ${y}`;
    }
  }
  return null;
}

function buildReference(rows, batch = 500) {
  const b = new fr.FileReferenceBuilder(PROFILES);
  for (let i = 0; i < rows.length; i += batch) b.accumulate(rows.slice(i, i + batch));
  return b.finish();
}

(async () => {
  console.log('file-reference:');

  // ── 1. Every total the figures give is the accumulator's ─────────────────────
  {
    const rnd = mulberry32(20261129);
    const rows = makeRows(3000, rnd);
    const ref = buildReference(rows);
    const seen = { total: 0, derived: 0, kinds: new Set() };
    for (let i = 0; i < 4000; i++) {
      const spec = randomSpec(rnd, rows);
      if (!fr.referenceCouldAnswer(spec, PROFILES)) continue;
      seen.total++;
      const got = fr.deriveReference(ref, spec, qs.applyFilters);
      if (got === null) continue;
      seen.derived++;
      const kind = `${spec.groupBy.length ? 'grouped' : 'total'}${spec.filters.length ? '+filtered' : ''}`;
      seen.kinds.add(kind);
      for (const a of spec.aggregations) seen.kinds.add(a.distinct ? 'distinct' : a.column === '*' ? 'count*' : a.type);
      const diff = sameRows(got, expectedOf(spec, rows), spec);
      assert.strictEqual(diff, null, `question ${i}: ${JSON.stringify(spec)}: ${diff}`);
    }
    console.log(`    (${seen.derived} of ${seen.total} questions answered from the figures)`);
    assert.ok(seen.derived >= 600, `the figures answered ${seen.derived} of ${seen.total} questions they could have`);
    for (const k of ['total', 'grouped', 'total+filtered', 'grouped+filtered', 'distinct', 'count*', 'count', 'sum', 'avg', 'min', 'max']) {
      assert.ok(seen.kinds.has(k), `the figures answered a question of kind ${k}`);
    }
    ok(`${seen.derived} random questions answered from the figures, each equal to the accumulator over the filtered rows`);
  }

  // ── 2. What the figures do not answer, and the bounds ────────────────────────
  {
    const rows = makeRows(3000, mulberry32(7));
    const ref = buildReference(rows);
    const sum = [{ type: 'sum', column: 'x', alias: 's' }];
    const no = (spec) => fr.deriveReference(ref, { contractVersion: 2, groupBy: [], aggregations: sum, filters: [], ...spec }, qs.applyFilters);
    assert.strictEqual(no({ groupBy: ['g', 'n'] }), null, 'two group-by columns');
    assert.strictEqual(no({ filters: [{ column: 'g', operator: 'equals', value: 'A' }, { column: 'n', operator: 'gt', value: 3 }] }), null, 'filters on two columns');
    assert.strictEqual(no({ groupBy: ['g'], filters: [{ column: 'n', operator: 'gt', value: 3 }] }), null, 'grouped by one column, filtered on another');
    assert.strictEqual(no({ groupBy: ['d'], dateTruncs: [{ column: 'd', granularity: 'month' }] }), null, 'a date grouping');
    assert.strictEqual(no({ groupBy: ['g'], aggregations: [{ type: 'count', column: 'n', distinct: true, alias: 'c' }] }), null, 'a distinct count by group');
    assert.strictEqual(no({ aggregations: [{ type: 'count', column: 'n', distinct: true, alias: 'c' }], filters: [{ column: 'n', operator: 'gt', value: 3 }] }), null, 'a distinct count under a filter');
    assert.strictEqual(fr.deriveReference(ref, { contractVersion: 2, groupBy: [], aggregations: sum, filters: [{ column: 'g', operator: 'equals', value: 'A' }] }), null, 'no evaluator passed');
    assert.strictEqual(no({ filters: [{ column: 'g', operator: 'equals', value: 'A', caseWhenSpec: { sourceCol: 'n', valueMap: [] } }] }), null, 'a value-map filter (it reads another column)');
    assert.strictEqual(no({ groupBy: ['g'], aggregations: [{ type: 'sum', column: 'g', alias: 's' }] }), null, 'a sum by group of a column that is not a number column');
    assert.strictEqual(no({ aggregations: [{ type: 'sum', column: 'unprofiled', alias: 's' }] }), null, 'a column with no profile');
    ok('two group-by columns, filters on two columns, date groupings, distinct counts by group or filtered, value maps: no figures');

    // The id column has 3,000 values: past 50 groups it keeps none, and past 2,500 distinct values over all columns it is
    // the column let go. x (about 3,000 different amounts) is let go for groups too.
    assert.strictEqual(no({ groupBy: ['id'] }), null, 'id keeps no groups past the cap');
    assert.strictEqual(no({ groupBy: ['x'] }), null, 'x keeps no groups past the cap');
    assert.strictEqual(no({ aggregations: [{ type: 'count', column: 'id', distinct: true, alias: 'c' }] }), null, 'id keeps no distinct count past the total cap');
    const dDistinct = fr.deriveReference(ref, { contractVersion: 2, groupBy: [], aggregations: [{ type: 'count', column: 'd', distinct: true, alias: 'c' }], filters: [] });
    assert.deepStrictEqual(dDistinct, expectedOf({ contractVersion: 2, groupBy: [], aggregations: [{ type: 'count', column: 'd', distinct: true, alias: 'c' }], filters: [] }, rows), 'a small column keeps its distinct count');
    ok('a column past the group cap or the distinct cap keeps no such figures; a small one keeps them');

    // The work bound: with 3 number columns and a work cap of 12, at most 4 grouped columns; the column with most groups goes.
    const wide = { ...PROFILES };
    for (let i = 0; i < 6; i++) wide[`k${i}`] = { primaryType: 'string' };
    const b = new fr.FileReferenceBuilder(wide);
    b.accumulate(rows.map((r, i) => ({ ...r, k0: i % 2, k1: i % 3, k2: i % 4, k3: i % 5, k4: i % 6, k5: i % 7 })));
    const w = b.finish();
    const grouped = w.groups.filter(Boolean).length;
    assert.ok(grouped <= 4, `${grouped} grouped columns kept`);
    ok(`with 3 number columns and a work cap of 12, ${grouped} grouped columns kept`);
  }

  // ── 3. typedCountDirty ────────────────────────────────────────────────────────
  {
    const rows = makeRows(2000, mulberry32(11));
    const ref = buildReference(rows);
    const direct = (col, test) => rows.filter((r) => !test(r[col])).length;
    assert.strictEqual(fr.typedCountDirtyOf(ref, ['n']), direct('n', (v) => typeof v === 'number' && Number.isFinite(v)));
    assert.strictEqual(fr.typedCountDirtyOf(ref, ['b']), direct('b', (v) => typeof v === 'boolean'));
    assert.strictEqual(fr.typedCountDirtyOf(ref, ['d']), direct('d', (v) => typeof v === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(v) && v !== '2024-02-30'));
    assert.strictEqual(fr.typedCountDirtyOf(ref, ['g']), null, 'a text column: not a typed column');
    assert.strictEqual(fr.typedCountDirtyOf(ref, []), 0);
    assert.ok(fr.typedCountDirtyOf(ref, ['n']) > 0 && fr.typedCountDirtyOf(ref, ['id']) > 0, 'blanks and placeholders are counted');
    assert.strictEqual(fr.typedClean('2024-02-29', 'date'), true);
    assert.strictEqual(fr.typedClean('2023-02-29', 'date'), false, 'not a calendar date');
    assert.strictEqual(fr.typedClean('2024-01-05T10:00:00', 'datetime'), false, 'no plain form for a date-time');
    assert.strictEqual(fr.typedClean(Infinity, 'number'), false);
    ok('typedCountDirty counts the values that are not plain numbers, calendar dates or booleans');
  }

  // ── 4. In the large-file check ────────────────────────────────────────────────
  {
    const f = path.join(home, 'sales.csv');
    const lines = ['transaction_date,region,customer_id,quantity'];
    for (let i = 0; i < 6000; i++) {
      const day = 1 + (i % 28);
      lines.push(`2024-01-${String(day).padStart(2, '0')},R${i % 3},${100 + (i % 450)},${(i % 7) + 1}`);
    }
    fs.writeFileSync(f, lines.join('\n') + '\n');
    const profiles = {
      transaction_date: buildValueProfile(['2024-01-01', '2024-01-15', '2024-01-28']),
      region: buildValueProfile(['R0', 'R1', 'R2']),
      customer_id: buildValueProfile([100, 250, 549]),
      quantity: buildValueProfile([1, 2, 3, 4, 5, 6, 7]),
    };
    assert.strictEqual(profiles.customer_id.primaryType, 'integer');
    // DuckDB's answer, worked out here from the same parse (a wrong one where a test wants it).
    const parsed = [];
    for (const line of lines.slice(1)) { const [transaction_date, region, customer_id, quantity] = line.split(','); parsed.push({ transaction_date, region, customer_id: Number(customer_id), quantity: Number(quantity) }); }
    let duckRuns = 0;
    let skew = 0;
    const realRun = engine.runSpecWithCounters;
    engine.runSpecWithCounters = async (spec) => {
      duckRuns++;
      const rows = expectedOf(spec, parsed).map((r) => { const o = { ...r }; for (const a of spec.aggregations) if (typeof o[a.alias] === 'number') o[a.alias] += skew; return o; });
      return { rows, counters: { totalSourceRows: 6000, filteredRows: 6000, nullMeasureRows: 0, dirtyCastCount: 0, groupBlankNullRows: 0 } };
    };
    const opts = { applyFilters: (rows, fl) => qs.applyFilters(rows, fl) };
    const ask = async (spec, until = (r) => !r.pending) => {
      let r;
      for (let i = 0; i < 400; i++) { r = await lfc.selfVerifyLargeFile(spec, profiles, f, opts); if (until(r)) break; await new Promise((x) => setTimeout(x, 15)); }
      return r;
    };
    const byRegion = { contractVersion: 2, groupBy: ['region'], aggregations: [{ type: 'sum', column: 'quantity', alias: 'q' }] };
    const avgQty = { contractVersion: 2, groupBy: [], aggregations: [{ type: 'avg', column: 'quantity', alias: 'a' }] };
    const janTen = { contractVersion: 2, groupBy: [], aggregations: [{ type: 'sum', column: 'quantity', alias: 'q' }], filters: [{ column: 'transaction_date', operator: 'gte', value: '2024-01-10' }, { column: 'transaction_date', operator: 'lte', value: '2024-01-12T23:59:59.999' }] };
    const customers = { contractVersion: 2, groupBy: [], aggregations: [{ type: 'count', column: 'customer_id', distinct: true, alias: 'c' }], typedCountColumns: ['customer_id'] };
    const twoCols = { contractVersion: 2, groupBy: ['region', 'transaction_date'], aggregations: [{ type: 'sum', column: 'quantity', alias: 'q' }] };
    try {
      lfc._resetLargeFileChecks();
      const first = await lfc.selfVerifyLargeFile(byRegion, profiles, f, opts);
      assert.strictEqual(first.pending, true, 'the first question starts a pass');
      // A second question the figures will answer waits for the same pass.
      const waiting = await lfc.selfVerifyLargeFile(avgQty, profiles, f, opts);
      assert.strictEqual(waiting.pending, true);
      assert.strictEqual(waiting.source, 'file-reference', 'it waits for the figures, not a pass of its own');
      const r1 = await ask(byRegion);
      assert.strictEqual(r1.checked, true, JSON.stringify(r1.progress));
      assert.strictEqual(r1.aggregateSelfVerified, true);
      assert.strictEqual(r1.source, 'file-stream');
      ok('the first question is checked by its own pass, which reads every row');

      const before = duckRuns;
      const t0 = Date.now();
      const r2 = await lfc.selfVerifyLargeFile(avgQty, profiles, f, opts);
      assert.strictEqual(r2.pending, false, 'answered at once');
      assert.strictEqual(r2.source, 'file-reference');
      assert.strictEqual(r2.checked && r2.realignmentClean && r2.aggregateSelfVerified, true);
      assert.strictEqual(r2.progress.rowsChecked, 6000, 'under the verdict of the pass that read every row');
      assert.strictEqual(duckRuns, before + 1, 'DuckDB asked once, and no pass over the file');
      ok(`a later question is answered from the figures at once (${Date.now() - t0} ms), checked against DuckDB`);

      const r3 = await lfc.selfVerifyLargeFile(janTen, profiles, f, opts);
      assert.strictEqual(r3.pending, false);
      assert.strictEqual(r3.source, 'file-reference');
      assert.strictEqual(r3.aggregateSelfVerified, true, 'a date range, from the figures per day');
      ok('a filtered later question (a date range) is answered from the figures per day');

      const r4 = await lfc.selfVerifyLargeFile(customers, profiles, f, opts);
      assert.strictEqual(r4.source, 'file-reference');
      assert.strictEqual(r4.typedCountDirty, 0);
      assert.strictEqual(r4.aggregateSelfVerified, true, 'a distinct count of a number column with every value a plain number');
      ok('a distinct count of a number column is answered when every value is a plain number');

      skew = 1;
      const r5 = await lfc.selfVerifyLargeFile({ ...avgQty, aggregations: [{ type: 'avg', column: 'quantity', alias: 'b' }] }, profiles, f, opts);
      assert.strictEqual(r5.source, 'file-reference');
      assert.strictEqual(r5.jsMatch, false);
      assert.strictEqual(r5.aggregateSelfVerified, false, 'a DuckDB answer that differs from the figures does not pass');
      skew = 0;
      ok('a DuckDB answer that differs from the figures is not given');

      const r6 = await lfc.selfVerifyLargeFile(twoCols, profiles, f, opts);
      assert.strictEqual(r6.pending, true, 'a question the figures do not answer gets its own pass');
      const r6b = await ask(twoCols);
      assert.strictEqual(r6b.source, 'file-stream');
      assert.strictEqual(r6b.aggregateSelfVerified, true);
      ok('a question the figures do not answer (two group-by columns) gets its own pass, as before');

      // The file changes: the figures were for the version the pass read.
      const st = fs.statSync(f);
      fs.utimesSync(f, st.atime, new Date(st.mtimeMs + 5000));
      const r7 = await lfc.selfVerifyLargeFile({ ...avgQty, aggregations: [{ type: 'avg', column: 'quantity', alias: 'c' }] }, profiles, f, opts);
      assert.strictEqual(r7.pending, true, 'a new version: a new pass, not the old figures');
      ok('a file changed since the pass is not answered from its figures');
    } finally {
      engine.runSpecWithCounters = realRun;
      lfc._resetLargeFileChecks();
    }

    // A placeholder in the counted column: the count is not given.
    const g = path.join(home, 'sales-placeholder.csv');
    const withNa = lines.slice();
    withNa[100] = '2024-01-05,R1,n/a,3';
    fs.writeFileSync(g, withNa.join('\n') + '\n');
    const parsedNa = parsed.slice();
    parsedNa[99] = { transaction_date: '2024-01-05', region: 'R1', customer_id: 'n/a', quantity: 3 };
    engine.runSpecWithCounters = async (spec) => ({ rows: expectedOf(spec, parsedNa), counters: { totalSourceRows: 6000, filteredRows: 6000, nullMeasureRows: 0, dirtyCastCount: 0, groupBlankNullRows: 0 } });
    try {
      lfc._resetLargeFileChecks();
      let r;
      for (let i = 0; i < 400; i++) { r = await lfc.selfVerifyLargeFile(customers, profiles, g, opts); if (!r.pending) break; await new Promise((x) => setTimeout(x, 15)); }
      assert.strictEqual(r.checked, true);
      assert.strictEqual(r.jsMatch, true, 'DuckDB and the reference agree');
      assert.strictEqual(r.typedCountDirty, 1, 'one placeholder');
      assert.strictEqual(r.aggregateSelfVerified, false, 'the platform would leave the placeholder out, so the count is not given');
      ok('a distinct count over a number column holding a placeholder ("n/a") is not given');
    } finally {
      engine.runSpecWithCounters = realRun;
      lfc._resetLargeFileChecks();
    }
  }

  console.log(`\n${pass} passed`);
})().catch((e) => { console.error(e); process.exit(1); });
