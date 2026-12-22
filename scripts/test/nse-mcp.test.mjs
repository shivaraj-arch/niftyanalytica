/** node --test scripts/test/ */
import test from 'node:test';
import assert from 'node:assert/strict';
import {
  McpError, buildClosedMarketStatus, callTool, fetchIndexSummary, pickIndexRow, toIndexSummary,
} from '../lib/nse-mcp.mjs';

/* A tools/call result as the server really sends it: JSON-RPC around an MCP
   content array whose text is itself JSON. */
function rpc(payload, { isError = false } = {}) {
  return {
    ok: true,
    status: 200,
    text: async () => JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      result: { content: [{ type: 'text', text: JSON.stringify(payload) }], isError },
    }),
  };
}

const stubFetch = (response) => async () => (typeof response === 'function' ? response() : response);

/* 22-Dec-2026, copied from the live server. Two rows because the tool's
   filter is a substring match: "NIFTY 50" also matches Nifty 500. */
const snapshot22Dec = {
  date: '2026-12-22',
  requested_date: '2026-12-22',
  total_indices: 153,
  count: 2,
  indices: [
    {
      indexName: 'Nifty 50', open: 25570.9, high: 25609.55, low: 25247.85, close: 25465.2,
      pointsChange: -97.35, pctChange: -0.38, volume: 247244748, turnoverCr: 22561.35,
      pe: 20.74, pb: 3.12, divYield: 1.34, date: '2026-12-22',
    },
    {
      indexName: 'Nifty 500', open: 23912.75, high: 23924.6, low: 23567.25, close: 23789.2,
      pointsChange: -127.3, pctChange: -0.53, volume: 2613200551, turnoverCr: 77403.54,
      pe: 22.22, pb: 3.33, divYield: 1.19, date: '2026-12-22',
    },
  ],
};

test('a tool result is unwrapped from both envelopes', async () => {
  const payload = await callTool('get_index_snapshot', {}, { fetch: stubFetch(rpc(snapshot22Dec)) });
  assert.equal(payload.indices.length, 2);
  assert.equal(payload.date, '2026-12-22');
});

test('an SSE-framed answer is read, not rejected', async () => {
  const body = 'event: message\ndata: {"jsonrpc":"2.0","id":1,"result":{"content":'
    + '[{"type":"text","text":"{\\"date\\":\\"2026-12-22\\"}"}]}}\n\n';
  const payload = await callTool('get_index_snapshot', {}, {
    fetch: stubFetch({ ok: true, status: 200, text: async () => body }),
  });
  assert.equal(payload.date, '2026-12-22');
});

test('a JSON-RPC error is raised, not returned as data', async () => {
  const body = { ok: true, status: 200, text: async () => JSON.stringify({
    jsonrpc: '2.0', id: 1, error: { code: -32601, message: 'Method not found' },
  }) };
  await assert.rejects(callTool('nope', {}, { fetch: stubFetch(body) }), /Method not found/);
});

test('a tool-level isError is raised', async () => {
  await assert.rejects(
    callTool('get_index_snapshot', {}, { fetch: stubFetch(rpc({ msg: 'bad date' }, { isError: true })) }),
    McpError,
  );
});

test('a failed HTTP call is raised', async () => {
  await assert.rejects(
    callTool('get_index_snapshot', {}, { fetch: stubFetch({ ok: false, status: 503, text: async () => '' }) }),
    /HTTP 503/,
  );
});

test('the right index is picked out of a substring match', () => {
  const row = pickIndexRow(snapshot22Dec, { date: '2026-12-22', indexName: 'NIFTY 50' });
  assert.equal(row.indexName, 'Nifty 50');
  assert.equal(row.close, 25465.2);
});

test('a close from another session is refused', () => {
  /* Asking for Sunday really does return Friday under a different date. */
  const sunday = {
    date: '2026-12-18',
    requested_date: '2026-12-20',
    indices: [{ ...snapshot22Dec.indices[0], date: '2026-12-18', close: 25728.55 }],
  };
  assert.equal(pickIndexRow(sunday, { date: '2026-12-20', indexName: 'NIFTY 50' }), null);
});

test('a row dated differently from its envelope is refused', () => {
  const mixed = { date: '2026-12-22', indices: [{ ...snapshot22Dec.indices[0], date: '2026-12-21' }] };
  assert.equal(pickIndexRow(mixed, { date: '2026-12-22', indexName: 'NIFTY 50' }), null);
});

test('an index the server does not know gives nothing', () => {
  const empty = { date: '2026-12-22', requested_date: '2026-12-22', count: 0, indices: [] };
  assert.equal(pickIndexRow(empty, { date: '2026-12-22', indexName: 'NIFTY 50' }), null);
});

test('the summary derives the base the index moved from', () => {
  const summary = toIndexSummary(snapshot22Dec.indices[0], 'NIFTY 50');
  // NSE's own live quote for 22-Dec reported previousClose 25562.55.
  assert.equal(summary.previousClose, 25562.55);
  assert.equal(summary.indexName, 'NIFTY 50', 'the canonical name, not the server casing');
  assert.equal(summary.last, 25465.2);
  assert.equal(summary.totalTradedValue, 225613500000, 'crore reported, rupees stored');
  assert.equal(summary.source, 'nse-mcp-bhavcopy');
});

test('the summary carries only what bhavcopy reports', () => {
  const summary = toIndexSummary(snapshot22Dec.indices[0], 'NIFTY 50');
  for (const absent of ['ffmc_sum', 'timeVal', 'yearHigh', 'yearLow']) {
    assert.ok(!(absent in summary), `${absent} must stay with the snapshot`);
  }
});

test('a dead server yields null, so the caller falls back', async () => {
  const messages = [];
  const summary = await fetchIndexSummary({
    date: '2026-12-22',
    fetch: async () => { throw new Error('ECONNREFUSED'); },
    delays: [],
    log: (m) => messages.push(m),
  });
  assert.equal(summary, null);
  assert.match(messages.join(' '), /ECONNREFUSED.*live snapshot/);
});

test('a transient failure is retried before giving up', async () => {
  let calls = 0;
  const waits = [];
  const summary = await fetchIndexSummary({
    date: '2026-12-22',
    fetch: async () => {
      calls += 1;
      if (calls < 2) throw new Error('reset');
      return rpc(snapshot22Dec);
    },
    delays: [1, 2],
    sleep: async (ms) => { waits.push(ms); },
    log: () => {},
  });
  assert.equal(calls, 2);
  assert.deepEqual(waits, [1]);
  assert.equal(summary.last, 25465.2);
});

test('a substituted date yields null rather than a wrong row', async () => {
  const messages = [];
  const stale = { ...snapshot22Dec, date: '2026-12-21', requested_date: '2026-12-22' };
  const summary = await fetchIndexSummary({
    date: '2026-12-22',
    fetch: stubFetch(rpc(stale)),
    delays: [],
    log: (m) => messages.push(m),
  });
  assert.equal(summary, null);
  assert.match(messages.join(' '), /latest it served: 2026-12-21/);
});

test('the kill switch skips the server entirely', async () => {
  process.env.NSE_MCP_DISABLED = '1';
  try {
    let called = false;
    const summary = await fetchIndexSummary({
      date: '2026-12-22',
      fetch: async () => { called = true; return rpc(snapshot22Dec); },
      log: () => {},
    });
    assert.equal(summary, null);
    assert.equal(called, false);
  } finally {
    delete process.env.NSE_MCP_DISABLED;
  }
});

test('a synthesised market status states only a closed session', () => {
  const summary = toIndexSummary(snapshot22Dec.indices[0], 'NIFTY 50');
  const status = buildClosedMarketStatus('2026-12-22', summary);
  assert.equal(status.marketStatus, 'Closed');
  assert.equal(status.tradeDate, '2026-12-22');
  assert.equal(status.last, 25465.2);
  assert.equal(status.marketStatusMessage, null);
});
