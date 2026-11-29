/**
 * The agent's copy of the platform realigner (2026-11-28).
 *
 * The agent runs the platform's realigner byte for byte (src/integrity/VENDORED.md). Its copy stayed at platform commit
 * be4e7d0 while the platform fixed how a number is scored (2026-11-25): a number was read by how it prints against a profile
 * built from the file's text, so every number cell failed its column's pattern. On the 10M-row size-test file every row then
 * left the realigner's fast path (30.4 s per 1M rows instead of 1.9 s) and was marked quarantined.
 *
 *   1. The stamp is this copy: its files are what the realigner imports here, and its hash is their text's.
 *   2. A number scores as the text it was written as (the platform's 2026-11-25 fix).
 *   3. The size-test file's first 1,000 rows, parsed as the agent's check parses them (numbers as numbers), with the profiles
 *      the platform built for that file: every row aligned. A row shifted one column right is still caught and repaired, and
 *      one shifted one column left is too (platform 2026-11-29), with the missing value left empty.
 *
 * Run: node __tests__/vendored-realigner.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { closureOf, sourceHash } = require('../../../scripts/realigner-closure.cjs');
const { VENDORED_REALIGNER } = require('../dist/integrity/vendored-stamp.js');
const { realignRows, checkRowAlignment, scoreValueAgainstProfile } = require('../dist/integrity/realigner-runtime.js');
const { buildValueProfile } = require('../dist/integrity/value-profile.js');
const { streamCsvRows } = require('../dist/parsers/stream-csv.js');
const { normalizeColumnName } = require('../dist/parsers/normalize.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };
const SRC = path.join(__dirname, '..', 'src');
const FIXTURES = path.join(__dirname, 'fixtures');

(async () => {
  console.log('1. the stamp is this copy');
  const closure = closureOf(SRC, 'integrity/realignment.ts', path.join(__dirname, '..'));
  assert.deepStrictEqual([...VENDORED_REALIGNER.files], closure.files, 'the stamp lists the files the realigner imports here');
  ok(`the stamp lists the ${closure.files.length} files the realigner imports`);
  assert.strictEqual(VENDORED_REALIGNER.sourceHash, sourceHash(SRC, closure.files), 'the stamp hashes this copy; run scripts/sync-integrity.mjs');
  ok("its hash is this copy's text");
  assert.ok(/^[0-9a-f]{40}$/.test(VENDORED_REALIGNER.platformCommit), 'the stamp names a committed platform version');
  ok(`taken at platform commit ${VENDORED_REALIGNER.platformCommit.slice(0, 8)}`);

  console.log('2. a number scores as the text it was written as');
  const price = buildValueProfile(['45.00', '180.00', '62.00', '310.50', '89.00', '24.50', '148.00', '97.00', '33.00', '420.00', '175.00', '12500.00']);
  assert.strictEqual(price.patterns && price.patterns.isCurrency, true, 'amounts written as text are profiled as amounts');
  assert.ok(scoreValueAgainstProfile(45, price) >= 0.7, `45 scores ${scoreValueAgainstProfile(45, price)}`);
  assert.strictEqual(scoreValueAgainstProfile(45, price), scoreValueAgainstProfile('45.00', price));
  assert.ok(scoreValueAgainstProfile(12500, price) >= 0.7, `12500 scores ${scoreValueAgainstProfile(12500, price)}`);
  ok('the number 45 scores as the text "45.00" does, and 12500 as an amount');
  assert.ok(scoreValueAgainstProfile('vial', price) < 0.3, 'a word in an amount column is still a mismatch');
  ok('a word in the amount column still scores as a mismatch');

  console.log("3. the size-test file with the profiles the platform built for it");
  const profiles = JSON.parse(fs.readFileSync(path.join(FIXTURES, 'size-test-profiles.json'), 'utf8'));
  const rows = [];
  let names = null;
  let order = null;
  for await (const raw of streamCsvRows(path.join(FIXTURES, 'size-test-1000.csv'))) {
    if (!names) { names = Object.keys(raw); order = names.map(normalizeColumnName); }
    const row = {};
    for (let i = 0; i < names.length; i++) row[order[i]] = raw[names[i]];
    rows.push(row);
  }
  assert.strictEqual(rows.length, 1000);
  assert.strictEqual(typeof rows[0].quantity, 'number', 'parsed as the check parses the file: numbers as numbers');
  const whole = realignRows(rows.map((r) => ({ ...r })), order, profiles, { quarantineMode: 'keep', exampleCap: 3 }).summary;
  assert.deepStrictEqual(
    { aligned: whole.aligned, realigned: whole.realigned, quarantined: whole.quarantined, suspectedShift: whole.suspectedShift },
    { aligned: 1000, realigned: 0, quarantined: 0, suspectedShift: 0 },
    'every row of the file is aligned (the stale copy marked every one quarantined)',
  );
  ok('all 1,000 rows aligned');

  // One extra value after region: everything from store_code on slides one column right (the last value falls off).
  const good = rows[1];
  const shifted = {
    ...good, store_code: 'West', product_sku: good.store_code, customer_id: good.product_sku,
    quantity: good.customer_id, unit_price: good.quantity, payment_status: good.unit_price,
  };
  assert.strictEqual(checkRowAlignment({ row: shifted, columnOrder: order, profiles }).kind, 'realigned');
  const out = realignRows([{ ...rows[0] }, { ...shifted }], order, profiles, { quarantineMode: 'keep', exampleCap: 3 });
  assert.strictEqual(out.summary.realigned, 1, 'the shifted row is repaired');
  assert.strictEqual(out.summary.aligned, 1);
  for (const c of ['store_code', 'product_sku', 'customer_id', 'quantity', 'unit_price']) {
    assert.strictEqual(out.rows[1][c], good[c], `${c} is back in its column`);
  }
  ok('a row shifted one column right is caught and its values put back');

  // One value missing after region: everything from store_code on slides one column LEFT, and the row ends one short. Until
  // platform commit 2026-11-29 this row was called aligned (every moved value is of its new column's type), and its totals
  // took the moved values; the agent's check then passed a file holding it.
  const missing = {
    ...good, store_code: good.product_sku, product_sku: good.customer_id, customer_id: good.quantity,
    quantity: good.unit_price, unit_price: good.payment_status, payment_status: '',
  };
  const left = checkRowAlignment({ row: missing, columnOrder: order, profiles });
  assert.strictEqual(left.kind, 'realigned', `the row missing its store code reads as ${left.kind}`);
  assert.strictEqual(left.realigned.store_code, null, 'the missing store code is left empty, not filled with a copy');
  for (const c of ['product_sku', 'customer_id', 'quantity', 'unit_price', 'payment_status']) {
    assert.strictEqual(left.realigned[c], good[c], `${c} is back in its column`);
  }
  const check = realignRows([{ ...rows[0] }, { ...missing }], order, profiles, { quarantineMode: 'keep', exampleCap: 3 }).summary;
  assert.strictEqual(check.realigned, 1, 'so the agent\'s check of a file holding it is not clean, and its raw totals are not given');
  ok('a row shifted one column left is caught: the missing store code empty, every value after it back in its column');

  console.log(`\n${pass} passed`);
})().catch((e) => { console.error(e); process.exit(1); });
