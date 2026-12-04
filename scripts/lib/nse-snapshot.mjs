// NSE migrated www.nseindia.com -> www.nseindia.in in Dec 2026. Keep this in
// step with NSE_ORIGIN in supabase/functions/_shared/nse_snapshot.ts.
const NSE_ORIGIN = 'https://www.nseindia.in';

// Replaces /api/equity-stockIndices?index=NIFTY%2050, which is a 404 on the new
// host. Rows carry the same fields; the wrapper nests them one level deeper and
// renames breadth to aduCount.
const NSE_CONSTITUENTS_URL =
  `${NSE_ORIGIN}/api/NextApi/apiClient/marketWatchApi?functionName=getIndicesData&symbol=NIFTY%2050`;

const NSE_BASE_HEADERS = {
  Accept: 'application/json',
  'Accept-Language': 'en-US,en;q=0.9',
  Referer: NSE_ORIGIN,
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
};

class NseRequestError extends Error {
  constructor(status, url) {
    super(`NSE request failed: ${status} ${url}`);
    this.status = status;
    this.url = url;
  }
}

function getCookieHeader(response) {
  const rawSetCookie = response.headers.get('set-cookie');
  return rawSetCookie
    ? rawSetCookie.split(/, (?=[^;]+=)/g).map((line) => line.split(';')[0]?.trim()).filter(Boolean).join('; ')
    : '';
}

async function bootstrapCookie() {
  const response = await fetch(NSE_ORIGIN, {
    headers: NSE_BASE_HEADERS,
  });

  if (!response.ok) {
    throw new Error(`Failed to bootstrap NSE session: ${response.status}`);
  }

  return getCookieHeader(response);
}

async function fetchNseJson(url, cookieHeader) {
  const response = await fetch(url, {
    headers: {
      ...NSE_BASE_HEADERS,
      ...(cookieHeader ? { Cookie: cookieHeader } : {}),
    },
  });

  if (!response.ok) {
    throw new NseRequestError(response.status, url);
  }

  return await response.json();
}

async function fetchNseJsonWithFallback(url) {
  try {
    return await fetchNseJson(url, '');
  } catch (error) {
    if (!(error instanceof NseRequestError) || ![401, 403].includes(error.status)) {
      throw error;
    }

    const cookieHeader = await bootstrapCookie();
    return await fetchNseJson(url, cookieHeader);
  }
}

// Flatten the market-watch response into the shape app.js reads: the NIFTY 50
// summary row stays in `data` alongside the constituents (app.js picks it out by
// symbol), and breadth moves to `advance`. `metadata` is deliberately omitted --
// app.js synthesises it with buildIndexMetadataFallback() from the summary row.
function normalizeConstituents(raw) {
  const inner = raw?.data ?? {};
  const rows = Array.isArray(inner.data) ? inner.data : [];
  if (rows.length === 0) {
    throw new Error('NSE returned no NIFTY 50 constituent rows.');
  }
  const adu = inner.aduCount ?? {};
  const breadth = (value) => (value === undefined || value === null ? '' : String(value));
  return {
    name: 'NIFTY 50',
    timestamp: typeof inner.timestamp === 'string' ? inner.timestamp : '',
    data: rows,
    advance: {
      advances: breadth(adu.advances),
      declines: breadth(adu.declines),
      unchanged: breadth(adu.unchange),
    },
    ...(inner.marketStatus ? { marketStatus: inner.marketStatus } : {}),
  };
}

export async function fetchExpiryDates(symbol = 'NIFTY') {
  const info = await fetchNseJsonWithFallback(
    `${NSE_ORIGIN}/api/option-chain-contract-info?symbol=${encodeURIComponent(symbol)}`,
  );
  const expiryDates = Array.isArray(info?.expiryDates) ? info.expiryDates : [];
  if (expiryDates.length === 0) {
    throw new Error('No option-chain expiry dates returned by NSE.');
  }
  return expiryDates;
}

export async function fetchOptionChain(expiry, symbol = 'NIFTY') {
  return await fetchNseJsonWithFallback(
    `${NSE_ORIGIN}/api/option-chain-v3?type=Indices&symbol=${encodeURIComponent(symbol)}`
      + `&expiry=${encodeURIComponent(expiry)}`,
  );
}

export async function fetchNseSnapshot() {
  const [constituentsRaw, fiiDii, expiryDates] = await Promise.all([
    fetchNseJsonWithFallback(NSE_CONSTITUENTS_URL),
    fetchNseJsonWithFallback(`${NSE_ORIGIN}/api/fiidiiTradeReact`),
    fetchExpiryDates('NIFTY'),
  ]);

  const optionChain = await fetchOptionChain(expiryDates[0], 'NIFTY');

  return {
    fetchedAt: new Date().toISOString(),
    contributors: normalizeConstituents(constituentsRaw),
    fiiDii,
    optionChain,
  };
}