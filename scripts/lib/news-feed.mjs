import https from 'node:https';

const IST_TIME_ZONE = 'Asia/Kolkata';
const MAX_HEADLINES = 12;
const MAX_HEADLINE_AGE_MS = 48 * 60 * 60 * 1000;
const SGX_NIFTY_URL = 'https://sgxnifty.org/';

// sgxnifty.org carries no ADRs and no crypto, so these come from CNBC's public
// quote endpoint. Indian ADRs are the useful half: they price HDFC Bank,
// Infosys and ICICI through the US session, which is a direct overnight read on
// tomorrow's heavyweights rather than a foreign cue. On 14-Sep INFY closed
// +4.79% and WIT +5.33% against a red US tape; NIFTY IT opened +2.94%.
const CNBC_QUOTE_URL = 'https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol';
const ADR_SYMBOLS = [
  ['INFY', 'Infosys'],
  ['WIT', 'Wipro'],
  ['HDB', 'HDFC Bank'],
  ['IBN', 'ICICI Bank'],
  ['RDY', "Dr Reddy's"],
  ['MMYT', 'MakeMyTrip'],
];
// Bitcoin rides in the world ticker next to Gold/Silver rather than forming a
// category of one — it reads as a risk-appetite gauge, not a separate asset class.
const CRYPTO_SYMBOLS = [
  ['BTC.CM=', 'Bitcoin'],
];

const RSS_QUERIES = [
  'india stock market OR nifty OR sensex when:1d',
  'site:livemint.com nifty OR stock market when:1d',
  'site:business-standard.com nifty OR stock market when:1d',
  'site:bloomberg.com markets OR economy when:1d',
];

// Google News names the publisher in each item's <source> tag and we carried
// that through untouched -- but Google indexes Facebook Pages as publishers, so
// on 2026-12-15 an anonymous futures tip sheet ("STOCK OF THE DAY / Buy Bharat
// Forge Futures: SL 1890 Tgt 1930, 1950, 1975") ran in the rail bylined
// "Facebook", and "Facebook" was then advertised in sourcesAvailable as though
// the site had chosen it. A markets rail should carry named publishers only, so
// this is the list and everything else is dropped.
export const ALLOWED_SOURCES = [
  'DD News',
  'Rediff MoneyWiz',
  'Livemint',
  'Upstox',
  'Business Standard',
  'Investing.com India',
  'News18',
  'Bloomberg',
];

function normalizeSourceName(value) {
  return String(value || '').trim().toLowerCase().replace(/\s+/g, ' ');
}

const ALLOWED_SOURCE_KEYS = ALLOWED_SOURCES.map(normalizeSourceName);
// Google labels one publisher more than one way between refreshes -- the domain
// form on one item, the masthead on the next. These resolve to entries above;
// they are the same outlets, not additions to the list. Without this,
// "Bloomberg.com" was dropped while "Bloomberg" went through.
const SOURCE_ALIASES = new Map([
  ['bloomberg.com', 'bloomberg'],
]);

// Google labels the same publisher's desks separately -- "Bloomberg" on one
// item, "Bloomberg Economics" on the next -- so an allowed name also matches its
// sub-desks. The match is on a word boundary, never a bare prefix, so a
// different publisher whose name merely starts the same cannot slip through.
export function isAllowedSource(source) {
  const raw = normalizeSourceName(source);
  const key = SOURCE_ALIASES.get(raw) || raw;
  return ALLOWED_SOURCE_KEYS.some((allowed) => key === allowed || key.startsWith(`${allowed} `));
}

function buildGoogleNewsRssUrl(query) {
  return `https://news.google.com/rss/search?q=${encodeURIComponent(query)}&hl=en-IN&gl=IN&ceid=IN:en`;
}

function fetchText(url, redirectCount = 0) {
  return new Promise((resolve, reject) => {
    https.get(url, {
      headers: {
        'user-agent': 'Mozilla/5.0',
        accept: 'application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8',
      },
    }, (response) => {
      const { statusCode = 0, headers } = response;

      if (statusCode >= 300 && statusCode < 400 && headers.location) {
        response.resume();
        if (redirectCount >= 5) {
          reject(new Error(`Too many redirects for ${url}`));
          return;
        }
        const nextUrl = headers.location.startsWith('http')
          ? headers.location
          : new URL(headers.location, url).toString();
        fetchText(nextUrl, redirectCount + 1).then(resolve).catch(reject);
        return;
      }

      if (statusCode !== 200) {
        response.resume();
        reject(new Error(`Request failed: ${statusCode} ${url}`));
        return;
      }

      let body = '';
      response.setEncoding('utf8');
      response.on('data', (chunk) => {
        body += chunk;
      });
      response.on('end', () => {
        resolve(body);
      });
    }).on('error', reject);
  });
}

function decodeHtml(value) {
  return String(value || '')
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1')
    .replace(/&#(\d+);/g, (_, code) => String.fromCharCode(Number(code)))
    .replace(/&#x([\da-f]+);/gi, (_, code) => String.fromCharCode(parseInt(code, 16)))
    .replace(/&amp;/g, '&')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&apos;/g, "'")
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&nbsp;/g, ' ')
    .trim();
}

function stripHtml(value) {
  return decodeHtml(String(value || '').replace(/<[^>]+>/g, ' '))
    .replace(/\s+/g, ' ')
    .trim();
}

function extractTagValue(xml, tagName) {
  const match = String(xml || '').match(new RegExp(`<${tagName}(?:\\s[^>]*)?>([\\s\\S]*?)<\\/${tagName}>`, 'i'));
  return match ? decodeHtml(match[1]) : '';
}

function normalizeHeadlineKey(value) {
  return decodeHtml(value)
    .toLowerCase()
    .replace(/&/g, ' and ')
    .replace(/\b(livemint|business standard|bloomberg|bloomberg economics)\b/g, '')
    .replace(/\s*[|:-]\s*(live|latest|update|updates)\b.*$/g, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}

export function formatIstDateLabel(date) {
  if (!(date instanceof Date) || Number.isNaN(date.getTime())) {
    return '-';
  }

  return `${new Intl.DateTimeFormat('en-IN', {
    timeZone: IST_TIME_ZONE,
    day: '2-digit',
    month: 'short',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: true,
  }).format(date)} IST`;
}

function parseRssItems(xml) {
  const itemMatches = String(xml || '').match(/<item>([\s\S]*?)<\/item>/gi) || [];

  return itemMatches.map((itemXml) => {
    const title = extractTagValue(itemXml, 'title');
    const link = extractTagValue(itemXml, 'link');
    const source = extractTagValue(itemXml, 'source') || 'Google News';
    const publishedAtRaw = extractTagValue(itemXml, 'pubDate');
    const publishedAt = new Date(publishedAtRaw);

    if (!title || !link || Number.isNaN(publishedAt.getTime())) {
      return null;
    }

    return {
      source,
      title,
      link,
      publishedAt,
      key: normalizeHeadlineKey(title),
    };
  }).filter(Boolean);
}

function parseNumber(value) {
  const numericValue = Number(String(value || '').replace(/,/g, '').trim());
  return Number.isFinite(numericValue) ? numericValue : 0;
}

// sgxnifty.org was rebuilt in November 2026. The "International" widget and its
// <table class="index-table"> rows are gone; the same four categories now ship as
// a JSON object on window.FD_SIDE, server-rendered on every page load. Rows are
// [name, last, change, changePercent, status, id], and the names arrive in full
// rather than truncated to twelve characters, so "NASDAQ COMPO" is now
// "Nasdaq Composite". window.FD_LIVE carries a polling URL instead, but its token
// is minted per page load and covers only the headline contract, so the embedded
// object stays the better source.
const SGX_FEED_GLOBAL = 'FD_SIDE';

function extractJsObjectLiteral(html, globalName) {
  const assignment = new RegExp(`window\\.${globalName}\\s*=\\s*`).exec(html);
  if (!assignment) {
    throw new Error(`window.${globalName} not found on SGX Nifty page.`);
  }

  const start = assignment.index + assignment[0].length;
  if (html[start] !== '{') {
    throw new Error(`window.${globalName} is not an object literal.`);
  }

  // Counted rather than matched with a regex: the payload nests arrays and
  // carries quoted names like "S&P 500", so a greedy match would run past the
  // object to the last brace on the page.
  let depth = 0;
  let inString = false;
  let escaped = false;
  for (let index = start; index < html.length; index += 1) {
    const char = html[index];
    if (inString) {
      if (escaped) {
        escaped = false;
      } else if (char === '\\') {
        escaped = true;
      } else if (char === '"') {
        inString = false;
      }
      continue;
    }
    if (char === '"') {
      inString = true;
    } else if (char === '{') {
      depth += 1;
    } else if (char === '}') {
      depth -= 1;
      if (depth === 0) {
        return html.slice(start, index + 1);
      }
    }
  }

  throw new Error(`window.${globalName} is unterminated on SGX Nifty page.`);
}

export function parseSgxMarketTape(html) {
  const feed = JSON.parse(extractJsObjectLiteral(html, SGX_FEED_GLOBAL));
  const updatedAt = new Date().toISOString();
  const items = [];

  for (const [category, rows] of Object.entries(feed)) {
    if (!Array.isArray(rows)) {
      continue;
    }

    for (const row of rows) {
      if (!Array.isArray(row)) {
        continue;
      }

      const [rawName, rawLast, , rawChangePercent, rawStatus] = row;
      const name = String(rawName ?? '').trim();
      const last = parseNumber(rawLast);
      const changePercent = parseNumber(rawChangePercent);
      const status = String(rawStatus ?? '').replace(/[^A-Za-z]/g, '') || 'Unknown';

      if (!name || !Number.isFinite(last) || last <= 0) {
        continue;
      }

      items.push({
        label: `${name} (${status})`,
        last,
        changePercent,
        source: `SGX Nifty / ${category}`,
        updatedAt,
      });
    }
  }

  if (!items.length) {
    throw new Error('SGX Nifty tape carried no usable rows.');
  }

  return items;
}

async function buildHeadlines() {
  const now = Date.now();
  const sourceErrors = [];
  const seen = new Set();
  const rejectedSources = new Set();
  const collected = [];

  await Promise.all(RSS_QUERIES.map(async (query) => {
    const feedUrl = buildGoogleNewsRssUrl(query);
    try {
      const xml = await fetchText(feedUrl);
      for (const item of parseRssItems(xml)) {
        if (!item.key) {
          continue;
        }
        // Ahead of the dedupe below on purpose: a rejected item must not claim
        // the key and lock an allowed publisher's copy of the same story out.
        if (!isAllowedSource(item.source)) {
          rejectedSources.add(item.source);
          continue;
        }
        if (seen.has(item.key)) {
          continue;
        }
        if ((now - item.publishedAt.getTime()) > MAX_HEADLINE_AGE_MS) {
          continue;
        }
        seen.add(item.key);
        collected.push(item);
      }
    } catch (error) {
      sourceErrors.push(error instanceof Error ? error.message : String(error));
    }
  }));

  const items = collected
    .sort((left, right) => right.publishedAt.getTime() - left.publishedAt.getTime())
    .slice(0, MAX_HEADLINES)
    .map((item) => ({
      source: item.source,
      title: item.title,
      link: item.link,
      publishedAt: item.publishedAt.toISOString(),
      publishedAtLabel: formatIstDateLabel(item.publishedAt),
    }));

  const sourcesRejected = [...rejectedSources].filter(Boolean).sort();
  // Google renames publishers from time to time, and a rename would otherwise
  // empty the rail in silence. Report it instead of shipping nothing.
  if (items.length === 0 && sourcesRejected.length > 0) {
    sourceErrors.push(
      `Every headline was dropped by the publisher allowlist (saw: ${sourcesRejected.join(', ')}).`,
    );
  }

  return {
    items,
    sourceErrors,
    sourcesAvailable: [...new Set(items.map((item) => item.source))],
    sourcesRejected,
  };
}

function parseCnbcQuotes(rawJson, specs, category) {
  const payload = JSON.parse(rawJson);
  const quotes = payload?.FormattedQuoteResult?.FormattedQuote || [];
  const names = new Map(specs);
  const items = [];

  for (const quote of quotes) {
    const symbol = String(quote?.symbol || '');
    const last = parseNumber(String(quote?.last || '').replace(/,/g, ''));
    if (!symbol || !Number.isFinite(last) || last <= 0) {
      continue;
    }
    const changePercent = parseNumber(String(quote?.change_pct || '').replace(/[%+]/g, ''));
    // Extended hours runs to 01:30 IST, so for a 09:00 brief it is the freshest
    // read available — carried separately rather than folded into the close.
    const extendedRaw = quote?.ExtendedMktQuote?.change_pct;
    const extended = extendedRaw ? parseNumber(String(extendedRaw).replace(/[%+]/g, '')) : null;
    const label = names.get(symbol) || quote?.shortName || symbol;
    const status = String(quote?.curmktstatus || '').includes('REG_MKT') ? 'Open' : 'Close';

    items.push({
      label: `${label} ${symbol} (${status})`,
      last,
      changePercent,
      ...(Number.isFinite(extended) ? { extendedChangePercent: extended } : {}),
      source: `CNBC / ${category}`,
      updatedAt: new Date().toISOString(),
    });
  }

  return items;
}

async function fetchCnbcTape(specs, category) {
  // Symbols go in the `symbols` query param, pipe-separated and NOT encoded —
  // putting them in the path returns 404.
  const symbols = specs.map(([symbol]) => symbol).join('|');
  const url = `${CNBC_QUOTE_URL}?symbols=${symbols}`
    + '&requestMethod=itv&noform=1&partnerId=2&fund=1&exthrs=1&output=json';
  try {
    return parseCnbcQuotes(await fetchText(url), specs, category);
  } catch (error) {
    console.warn(`CNBC ${category} tape failed: ${error instanceof Error ? error.message : String(error)}`);
    return [];
  }
}

async function buildMarketTape() {
  let parsedItems = [];

  try {
    const html = await fetchText(SGX_NIFTY_URL);
    parsedItems = parseSgxMarketTape(html);
  } catch (error) {
    console.warn(error instanceof Error ? error.message : String(error));
  }

  // Appended after the sgxnifty rows so ADRs and crypto read as their own
  // categories downstream rather than as more "International" cues.
  const [adrItems, cryptoItems] = await Promise.all([
    fetchCnbcTape(ADR_SYMBOLS, 'ADR'),
    fetchCnbcTape(CRYPTO_SYMBOLS, 'Commodities'),
  ]);

  return {
    updatedAt: new Date().toISOString(),
    items: [...parsedItems, ...adrItems, ...cryptoItems],
  };
}

export async function buildNewsBundle() {
  const now = new Date();
  const [marketTape, headlinePayload] = await Promise.all([
    buildMarketTape(),
    buildHeadlines(),
  ]);

  return {
    marketTape,
    newsFeed: {
      updatedAt: now.toISOString(),
      updatedAtLabel: formatIstDateLabel(now),
      items: headlinePayload.items,
      sourcesAvailable: headlinePayload.sourcesAvailable,
      sourcesRejected: headlinePayload.sourcesRejected,
      sourceErrors: headlinePayload.sourceErrors,
    },
  };
}