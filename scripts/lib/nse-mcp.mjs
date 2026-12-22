/* Client for NSE's official MCP servers.

   These speak JSON-RPC over plain HTTPS with no cookie bootstrap and no
   Akamai challenge, which is the whole reason to prefer them: the equivalent
   scrape needs a session against www.nseindia.in and still draws a 403 from
   CI often enough to have cost us a day's index data on 16 Dec.

   Only the bhavcopy server is used here, for end-of-day index values. Nothing
   in this file may become required: every caller keeps the live-snapshot path
   as its fallback, because an NSE service we have no contract with can stop
   answering at any time. */

export const BHAVCOPY_MCP_URL = "https://mcp.nseindia.in/bhavcopy/cm/mcp";

/* Short ladder: unlike the nsearchives archive, a failure here costs nothing
   -- the caller falls back to the snapshot -- so there is no reason to hold a
   nightly job open for minutes. */
export const MCP_RETRY_DELAYS_MS = [1000, 3000];
export const MCP_TIMEOUT_MS = 15000;

export class McpError extends Error {
  constructor(message) {
    super(message);
    this.name = "McpError";
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/* The spec lets a server answer a tools/call over SSE even when the request
   would accept plain JSON, so unwrap that shape rather than failing on it. */
function unwrapTransport(raw) {
  const text = String(raw ?? "");
  if (!/^\s*(event|data|id|retry):/m.test(text)) {
    return text;
  }
  const payloads = [...text.matchAll(/^data:\s?(.*)$/gm)].map((match) => match[1]);
  if (payloads.length === 0) {
    throw new McpError("SSE response carried no data frame");
  }
  return payloads.join("");
}

/* Calls one tool and returns its JSON payload. MCP wraps a tool result in two
   envelopes -- the JSON-RPC result, then a content array whose text is itself
   JSON -- and an error can hide in either, so both are checked. */
export async function callTool(name, args, options = {}) {
  const url = options.url ?? process.env.NSE_MCP_URL ?? BHAVCOPY_MCP_URL;
  const fetchImpl = options.fetch ?? globalThis.fetch;
  const timeoutMs = options.timeoutMs ?? MCP_TIMEOUT_MS;

  const response = await fetchImpl(url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name, arguments: args },
    }),
    signal: AbortSignal.timeout(timeoutMs),
  });

  if (!response.ok) {
    throw new McpError(`${name}: HTTP ${response.status}`);
  }

  const envelope = JSON.parse(unwrapTransport(await response.text()));
  if (envelope.error) {
    throw new McpError(`${name}: ${envelope.error.message ?? JSON.stringify(envelope.error)}`);
  }

  const result = envelope.result;
  const text = result?.content?.[0]?.text;
  if (typeof text !== "string") {
    throw new McpError(`${name}: no text content in result`);
  }
  if (result.isError) {
    throw new McpError(`${name}: ${text.slice(0, 200)}`);
  }

  return JSON.parse(text);
}

async function callToolWithRetries(name, args, options = {}) {
  const delays = options.delays ?? MCP_RETRY_DELAYS_MS;
  const wait = options.sleep ?? sleep;
  let attempt = 0;
  for (;;) {
    try {
      return await callTool(name, args, options);
    } catch (error) {
      const delay = delays[attempt];
      if (delay === undefined) {
        throw error;
      }
      await wait(delay);
      attempt += 1;
    }
  }
}

const normaliseName = (value) => String(value ?? "").replace(/\s+/g, " ").trim().toLowerCase();

/* get_index_snapshot substitutes data rather than refusing: ask it for a
   Sunday and it answers with Friday's close under a different "date", and ask
   for a future date and it answers with the latest it has plus a "warning".
   Its filter is a substring match too, so "NIFTY 50" also returns Nifty 500.
   Both the envelope's date and the row's own date must equal the date asked
   for, or this returns null and the caller uses the snapshot -- a close from
   another session is worse than no row at all. */
export function pickIndexRow(payload, { date, indexName }) {
  if (!payload || payload.date !== date) {
    return null;
  }
  const wanted = normaliseName(indexName);
  const rows = Array.isArray(payload.indices) ? payload.indices : [];
  return rows.find((row) => normaliseName(row?.indexName) === wanted && row?.date === date) ?? null;
}

const round2 = (value) => Math.round(value * 100) / 100;

/* Shapes a bhavcopy row like the contributors metadata the callers already
   merge, so only the fields NSE's EOD file actually carries are present:
   whatever else the snapshot holds (ffmc_sum, timeVal, yearHigh, yearLow)
   survives the merge instead of being overwritten with nothing. */
export function toIndexSummary(row, canonicalName) {
  const close = Number(row.close);
  const change = Number(row.pointsChange);
  return {
    indexName: canonicalName ?? row.indexName,
    last: close,
    open: Number(row.open),
    high: Number(row.high),
    low: Number(row.low),
    // Bhavcopy publishes the move, not the base it moved from.
    previousClose: round2(close - change),
    change,
    percChange: Number(row.pctChange),
    totalTradedVolume: Number(row.volume),
    // Our CSV stores rupees; bhavcopy reports crore. The result is close to
    // but not the same as the live index API's figure -- 22,561.35 Cr here
    // against 22,561.23 Cr from the scrape on 22 Dec, about 12 lakh apart --
    // because they are two different published numbers, not a rounding of
    // one. Taking this one keeps the whole row on a single source.
    totalTradedValue: Math.round(Number(row.turnoverCr) * 1e7),
    pe: row.pe ?? null,
    pb: row.pb ?? null,
    divYield: row.divYield ?? null,
    source: "nse-mcp-bhavcopy",
  };
}

/* An end-of-day bhavcopy row describes a session that has closed, so this
   states only what that row supports. */
export function buildClosedMarketStatus(date, summary) {
  return {
    market: "Capital Market",
    marketStatus: "Closed",
    tradeDate: date,
    index: summary.indexName,
    last: summary.last,
    variation: summary.change,
    percentChange: summary.percChange,
    marketStatusMessage: null,
    source: summary.source,
  };
}

/* Returns the index's end-of-day summary for exactly this date, or null with
   the reason logged. Never throws: the caller's fallback is the point. */
export async function fetchIndexSummary(options) {
  const { date, indexName = "NIFTY 50" } = options;
  const log = options.log ?? ((message) => console.log(message));

  if (process.env.NSE_MCP_DISABLED) {
    log(`NSE MCP disabled by NSE_MCP_DISABLED; using the live snapshot for ${date}.`);
    return null;
  }

  try {
    const payload = await callToolWithRetries(
      "get_index_snapshot",
      { date, filter: indexName },
      options,
    );
    const row = pickIndexRow(payload, { date, indexName });
    if (!row) {
      const served = payload?.date ?? "none";
      log(`NSE MCP has no ${indexName} row for ${date} (latest it served: ${served}); `
        + "using the live snapshot.");
      return null;
    }
    const summary = toIndexSummary(row, indexName);
    log(`NSE MCP bhavcopy served ${indexName} for ${date}: close ${summary.last}, `
      + `turnover ${Math.round(summary.totalTradedValue / 1e7)} Cr.`);
    return summary;
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    log(`NSE MCP unavailable (${reason}); using the live snapshot for ${date}.`);
    return null;
  }
}
