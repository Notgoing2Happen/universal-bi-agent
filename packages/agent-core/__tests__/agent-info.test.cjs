/**
 * The agent says what it is on every connect and every poll (2026-11-29, v0.1.61).
 *
 * Until v0.1.60 it said so once, at startup, to POST /api/agent/register, which nothing on the platform read; when that
 * one post failed after an install it was never sent again. Now the event stream's connect and every poll carry
 * X-Agent-Version and X-Agent-Capabilities (src/agent-info.ts), and the platform shows them on the agent keys list.
 *
 *   1. The headers say this agent's version and what it can do, with the realigner copy it runs.
 *   2. Describing the agent never stops it working: with no version, or one no client could send as a header, there are
 *      no headers (the request still goes) and the reason is logged once.
 *   3. They fit what the platform reads (a version like 0.1.61, capabilities under 2,048 bytes, a 64-hex hash).
 *   4. The built package exports them, and the sidecar (apps/desktop/sidecar/main.mjs) sends them on the stream's connect
 *      and on every poll, read fresh each time, and no longer registers.
 *
 * Run: node __tests__/agent-info.test.cjs   (after `npm run build`)
 */
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const info = require('../dist/agent-info.js');
const { __resetAgentVersionCacheForTests } = require('../dist/version.js');
const { VENDORED_REALIGNER } = require('../dist/integrity/vendored-stamp.js');

let pass = 0;
const ok = (n) => { pass++; console.log('  ✓ ' + n); };
const withVersion = (v) => {
  if (v === undefined) delete process.env.AGENT_VERSION; else process.env.AGENT_VERSION = v;
  __resetAgentVersionCacheForTests();
  info.__resetAgentInfoForTests();
};

console.log('agent-info:');
const savedEnv = { v: process.env.AGENT_VERSION, rpc: process.env.AGENT_DUCKDB_RPC_PORT, allow: process.env.AGENT_ALLOW_NATIVE_ENGINE };
try {
  delete process.env.AGENT_ALLOW_NATIVE_ENGINE;
  process.env.AGENT_DUCKDB_RPC_PORT = '45999';
  {
    withVersion('0.1.61');
    const h = info.agentInfoHeaders({ allowNativeEngine: false });
    assert.deepStrictEqual(Object.keys(h).sort(), ['X-Agent-Capabilities', 'X-Agent-Version']);
    assert.strictEqual(h['X-Agent-Version'], '0.1.61');
    const caps = JSON.parse(h['X-Agent-Capabilities']);
    assert.deepStrictEqual(caps, {
      supportsPushdown: true,
      pushdownContractVersion: 1,
      supportsChunkedResponse: true,
      supportsDuckdb: true,
      canAcquireDuckdb: false,
      querySpecContractVersion: 2,
      realignerSourceHash: VENDORED_REALIGNER.sourceHash,
    });
    ok('the headers say the version and what the agent can do, with the realigner copy it runs');
  }
  {
    withVersion('0.1.61');
    assert.strictEqual(JSON.parse(info.agentInfoHeaders({ allowNativeEngine: true })['X-Agent-Capabilities']).canAcquireDuckdb, true);
    delete process.env.AGENT_DUCKDB_RPC_PORT;
    const now = JSON.parse(info.agentInfoHeaders(null)['X-Agent-Capabilities']);
    assert.strictEqual(now.supportsDuckdb, require('../dist/duckdb-engine.js').isDuckdbAvailable());
    process.env.AGENT_DUCKDB_RPC_PORT = '45999';
    ok('what it can do is read when the headers are made: the engine policy and whether DuckDB is there now');
  }
  {
    const logged = [];
    withVersion(undefined);
    assert.deepStrictEqual(info.agentInfoHeaders(null, (m) => logged.push(m)), {});
    assert.deepStrictEqual(info.agentInfoHeaders(null, (m) => logged.push(m)), {});
    assert.strictEqual(logged.length, 1, 'logged once');
    assert.ok(/sending no version/.test(logged[0]) && /AGENT_VERSION/.test(logged[0]), logged[0]);
    withVersion('0.1.61\r\nX-Other: 1');
    const logged2 = [];
    assert.deepStrictEqual(info.agentInfoHeaders(null, (m) => logged2.push(m)), {});
    assert.ok(/cannot be sent as a header/.test(logged2[0]), logged2[0]);
    ok('with no version, or one fetch would refuse, there are no headers and no throw, and the reason is logged once');
  }
  {
    withVersion('0.1.61');
    const h = info.agentInfoHeaders(null);
    // The platform's reader (apps/web/lib/agent-info.ts): a version of this shape, capabilities of at most 2,048 bytes,
    // and a realigner hash of 64 hex characters, or it keeps none of them.
    assert.ok(/^\d{1,4}\.\d{1,4}\.\d{1,6}(?:[-+][0-9A-Za-z.-]{1,32})?$/.test(h['X-Agent-Version']));
    assert.ok(Buffer.byteLength(h['X-Agent-Capabilities']) <= 2048);
    assert.ok(/^[0-9a-f]{64}$/.test(JSON.parse(h['X-Agent-Capabilities']).realignerSourceHash));
    // Every header value fetch sends: no line breaks, printable ASCII.
    for (const v of Object.values(h)) assert.ok(/^[\x20-\x7e]+$/.test(v));
    new Headers(h);
    ok('they fit what the platform reads, and fetch accepts them');
  }
  {
    const index = require('../dist/index.js');
    assert.strictEqual(typeof index.agentInfoHeaders, 'function', 'the package exports agentInfoHeaders');
    const src = fs.readFileSync(path.join(__dirname, '..', '..', '..', 'apps', 'desktop', 'sidecar', 'main.mjs'), 'utf8').replace(/\r\n/g, '\n');
    const imports = src.slice(src.indexOf('import {\n  startQueryServer'), src.indexOf("} from '@universal-bi/agent-core';"));
    assert.ok(/\n  agentInfoHeaders,\n/.test(imports), 'the sidecar imports it from agent-core');
    const code = src.split('\n').filter((l) => !/^\s*\/\//.test(l)).join('\n');
    assert.ok(!/api\/agent\/register/.test(code), 'no registration');
    for (const [fn, route] of [['startQuerySseStream', '/api/agent/queries/stream'], ['startQueryPolling', '/api/agent/queries']]) {
      const at = code.indexOf(`async function ${fn}(`);
      assert.ok(at > 0, fn);
      const body = code.slice(at, code.indexOf('\n}\n', at));
      const loop = body.slice(body.indexOf('while (queryRelayActive)'));
      const call = loop.indexOf(`fetch(\`\${config.platformUrl}${route}\``);
      assert.ok(call > 0, `${fn} fetches ${route} inside its loop`);
      const headers = loop.slice(call, loop.indexOf('signal:', call));
      assert.ok(/\.\.\.agentInfoHeaders\(loadConfig\(\)\)/.test(headers), `${fn} sends the headers, read fresh, on each request`);
    }
    ok('the built package exports it; the sidecar sends it on the stream\'s connect and every poll, and no longer registers');
  }
} finally {
  for (const [k, v] of [['AGENT_VERSION', savedEnv.v], ['AGENT_DUCKDB_RPC_PORT', savedEnv.rpc], ['AGENT_ALLOW_NATIVE_ENGINE', savedEnv.allow]]) {
    if (v === undefined) delete process.env[k]; else process.env[k] = v;
  }
}
console.log(`\n${pass} passed`);
