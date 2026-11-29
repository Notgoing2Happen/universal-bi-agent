/**
 * A relay query's result is delivered, or sent again; never replaced by the delivery's own error (2026-11-29).
 *
 * On prod a raw read of a big file was refused correctly (413), but posting that refusal back to the platform failed (a
 * connection that did not open within undici's 10 s), and the sidecar then posted the post's own error as the query's
 * result. The platform read `{"error":"fetch failed"}` as the agent's answer, not the 413 that sends a big file's question
 * to the agent's engine, and the question failed.
 *
 *   1. deliverResult sends the same body again after a failed post, and stops at the first success.
 *   2. When every attempt fails it throws the last error, after one attempt more than there are waits.
 *   3. The sidecar (apps/desktop/sidecar/main.mjs) delivers every relay result through it, and posts an error as a
 *      query's result only when the query itself failed on this machine.
 *
 * Run: node __tests__/relay-delivery.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { deliverResult, DEFAULT_DELIVERY_WAITS_MS } = require('../dist/relay-delivery.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };
const noSleep = async () => {};

(async () => {
  console.log('relay-delivery:');
  {
    const sent = [];
    const body = { error: 'Local query failed: 413' };
    let fails = 2;
    const attempts = await deliverResult(async () => { sent.push(body); if (fails-- > 0) throw new Error('fetch failed'); }, { sleep: noSleep });
    assert.strictEqual(attempts, 3);
    assert.strictEqual(sent.length, 3);
    assert.ok(sent.every((b) => b === body), 'the same result each time');
    ok('a failed post is sent again with the same result, and delivery stops at the first success');
  }
  {
    const waits = [];
    let n = 0;
    await assert.rejects(deliverResult(async () => { n++; throw new Error(`attempt ${n}`); }, { sleep: async (ms) => { waits.push(ms); } }), /attempt 3/);
    assert.strictEqual(n, DEFAULT_DELIVERY_WAITS_MS.length + 1);
    assert.deepStrictEqual(waits, DEFAULT_DELIVERY_WAITS_MS);
    ok(`after ${n} failed attempts (${DEFAULT_DELIVERY_WAITS_MS.join(' ms, ')} ms apart) the last error is thrown`);
  }
  {
    const src = fs.readFileSync(path.join(__dirname, '..', '..', '..', 'apps', 'desktop', 'sidecar', 'main.mjs'), 'utf8').replace(/\r\n/g, '\n');
    const at = src.indexOf('async function processRelayQuery(');
    assert.ok(at > 0, 'processRelayQuery is in main.mjs');
    const end = src.indexOf('\n}\n', at);
    const fn = src.slice(at, end);
    assert.ok(/await postResultWithRetry\(query\.id, resultBody, config\)/.test(fn), 'the result is delivered with retries');
    assert.ok(!/postSingleResult\(/.test(fn), 'no direct post that could be replaced by its own error');
    assert.ok(!/\{ error: (postErr|e)\.message \}/.test(fn), 'a delivery error is never posted as the query\'s result');
    assert.ok(/resultBody = \{ error: queryErr\.message \}/.test(fn), 'only the query failing here is its error');
    const post = src.slice(src.indexOf('async function postSingleResult('), src.indexOf('function postResultWithRetry('));
    assert.ok(/res\.status >= 500\) throw/.test(post), 'a server error is a delivery that did not happen');
    ok('the sidecar delivers every relay result with retries, and posts an error only when the query itself failed');
  }
  console.log(`\n${pass} passed`);
})().catch((e) => { console.error(e); process.exit(1); });
