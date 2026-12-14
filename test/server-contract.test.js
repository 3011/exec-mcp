import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { createServer } from '../dist/src/server.js';
import { parseConfig } from '../dist/src/config.js';
import { remoteTestEnv } from '../scripts/helpers.js';

const toolsListFixture = await readFile(new URL('./fixtures/tools-list.json', import.meta.url), 'utf8');
const metricsFixture = await readFile(new URL('./fixtures/metrics-initial.txt', import.meta.url), 'utf8');

async function withServer(fn) {
  const config = parseConfig({
    HOST: '127.0.0.1',
    PORT: '0',
    ALLOWED_CWDS: '/tmp',
    DEFAULT_CWD: '/tmp',
    MAX_CONCURRENT_EXECS: '1',
    ...remoteTestEnv()
  });
  const instance = createServer(config);
  instance.server.listen(0, '127.0.0.1');
  await once(instance.server, 'listening');
  try {
    await fn(`http://127.0.0.1:${instance.server.address().port}`, instance);
  } finally {
    instance.runner.registry.close();
    await new Promise((resolve) => instance.server.close(resolve));
  }
}

test('tools/list full response remains byte-stable', async () => {
  await withServer(async (base) => {
    const response = await fetch(`${base}/mcp`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 77, method: 'tools/list', params: {} })
    });
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('content-type'), 'application/json');
    const actual = `${JSON.stringify(await response.json(), null, 2)}\n`;
    assert.equal(actual, toolsListFixture);
  });
});

test('initial metrics text and content type remain stable', async () => {
  await withServer(async (base) => {
    const response = await fetch(`${base}/metrics`);
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('content-type'), 'text/plain; version=0.0.4');
    const actual = (await response.text()).replace(/process_resident_memory_bytes \d+/, 'process_resident_memory_bytes <rss>');
    assert.equal(actual, metricsFixture);
  });
});

test('MCP notification keeps the existing no-response behavior', async () => {
  await withServer(async (base) => {
    const response = await fetch(`${base}/mcp`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized', params: {} })
    });
    assert.equal(response.status, 202);
    assert.equal(response.headers.get('content-type'), 'application/json');
    assert.equal(await response.text(), '{}');
  });
});

test('standalone server exits cleanly on SIGTERM', async () => {
  const child = spawn(process.execPath, ['dist/src/server.js'], {
    cwd: new URL('..', import.meta.url),
    env: {
      ...process.env,
      HOST: '127.0.0.1',
      PORT: '0',
      METRICS_PORT: '0',
      ALLOWED_CWDS: '/tmp',
      DEFAULT_CWD: '/tmp',
      ...remoteTestEnv()
    },
    stdio: ['ignore', 'ignore', 'pipe']
  });

  let stderr = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', (chunk) => { stderr += chunk; });

  const deadline = Date.now() + 5000;
  while (!stderr.includes('exec-mcp listening on') && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.match(stderr, /exec-mcp listening on 127\.0\.0\.1:\d+/);

  child.kill('SIGTERM');
  const [code, signal] = await once(child, 'close');
  assert.equal(code, 0);
  assert.equal(signal, null);
  assert.match(stderr, /received SIGTERM, shutting down/);
});

// Version negotiation uses the public HTTP endpoint, not the handler directly.
const handshakeVersions = ['2025-11-25', '2025-06-18', '2025-03-26'];
const clientInfo = { name: 'local-compat-check', version: '1.0' };
function postMcp(base, message, headers = {}) {
  return fetch(`${base}/mcp`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream', ...headers },
    body: JSON.stringify({ jsonrpc: '2.0', ...message })
  });
}
async function initializeMcp(base, requested) {
  const response = await postMcp(base, {
    id: 'init', method: 'initialize',
    params: { protocolVersion: requested, capabilities: {}, clientInfo }
  });
  assert.equal(response.status, 200);
  const { id, result } = await response.json();
  assert.equal(id, 'init');
  assert.equal(result.serverInfo.name, 'exec-mcp');
  assert.ok(result.capabilities.tools);
  assert.notEqual(result.capabilities.tools.listChanged, true);
  const sessionId = response.headers.get('mcp-session-id');
  assert.ok(sessionId);
  return { version: result.protocolVersion, sessionId };
}

for (const version of handshakeVersions) {
  test(`Streamable HTTP ${version}: handshake, notification, ping, stable tools and read-only call`, async () => {
    await withServer(async base => {
      const session = await initializeMcp(base, version);
      assert.equal(session.version, version);
      const headers = { 'mcp-session-id': session.sessionId };
      if (version !== '2025-03-26') headers['mcp-protocol-version'] = version;

      const ack = await postMcp(base, { method: 'notifications/initialized', params: {} }, headers);
      assert.equal(ack.status, 202);
      assert.equal(ack.headers.get('content-type'), null);
      assert.equal(await ack.text(), '');
      const ping = await postMcp(base, { id: 0, method: 'ping' }, headers);
      assert.equal(ping.status, 200);
      assert.equal(ping.headers.get('mcp-session-id'), session.sessionId);
      assert.deepEqual(await ping.json(), { jsonrpc: '2.0', id: 0, result: {} });
      const list = await postMcp(base, { id: 77, method: 'tools/list', params: {} }, headers);
      assert.equal(list.status, 200);
      assert.equal(`${JSON.stringify(await list.json(), null, 2)}\n`, toolsListFixture);
      const call = await postMcp(base, {
        id: 78, method: 'tools/call', params: { name: 'list_active_execs', arguments: {} }
      }, headers);
      assert.equal(call.status, 200);
      const output = await call.json();
      assert.equal(output.id, 78);
      assert.equal(output.result.isError, false);
      assert.equal(output.result.structuredContent.total_active, 0);
    });
  });
}

test('initialize counter-offers the newest handshake version instead of echoing unsupported versions', async () => {
  await withServer(async base => {
    for (const offered of ['2026-07-28', '2024-11-05']) {
      assert.equal((await initializeMcp(base, offered)).version, '2025-11-25');
    }
  });
});

test('modern discovery and direct tools requests signal legacy fallback before dispatch', async () => {
  await withServer(async base => {
    const version = '2026-07-28';
    const _meta = {
      'io.modelcontextprotocol/protocolVersion': version,
      'io.modelcontextprotocol/clientInfo': clientInfo,
      'io.modelcontextprotocol/clientCapabilities': {}
    };
    for (const method of ['server/discover', 'tools/list', 'tools/call']) {
      const headers = { 'mcp-protocol-version': version, 'mcp-method': method };
      const params = { _meta };
      if (method === 'tools/call') {
        headers['mcp-name'] = params.name = 'list_active_execs';
        params.arguments = {};
      }
      const response = await postMcp(base, { id: method, method, params }, headers);
      assert.equal(response.status, 400);
      assert.equal(await response.text(), '');
      assert.equal(response.headers.has('mcp-session-id'), false);
    }
    const session = await initializeMcp(base, '2025-11-25');
    assert.equal(session.version, '2025-11-25');
  });
});

test('GET and DELETE signal no standalone stream or explicit session termination', async () => {
  await withServer(async base => {
    const session = await initializeMcp(base, '2025-11-25');
    for (const method of ['GET', 'DELETE']) {
      const response = await fetch(`${base}/mcp`, {
        method, headers: { accept: 'text/event-stream', 'mcp-session-id': session.sessionId, 'mcp-protocol-version': session.version }
      });
      assert.equal(response.status, 405);
      assert.equal(response.headers.get('allow'), 'POST');
    }
  });
});
