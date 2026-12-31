const currency = new Intl.NumberFormat('en-IN', { maximumFractionDigits: 2 });
const compactNumber = new Intl.NumberFormat('en-IN', { notation: 'compact', maximumFractionDigits: 1 });

const chartState = {};
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const WEEKDAYS = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const AI_REFRESH_HOURS = [6, 9, 12, 15, 18, 21];
const REALTIME_REFRESH_MS = 60 * 1000;
const MARKET_TAPE_REFRESH_MS = 3 * 60 * 1000;
const IST_TIMEZONE = 'Asia/Kolkata';
// How old a snapshot may be before the page stops presenting it as live. While
// a session is on, the refresh runs every minute, so anything past 20 minutes
// is a stall; once it is over, the last print legitimately stands until the
// next open. The previous 36-hour figure was never read anywhere, so a snapshot
// frozen at the prior session's close rendered as the live market -- which is
// how 3-Dec's breadth and constituents were shown during 4-Dec's session.
const STALE_SNAPSHOT_OPEN_MAX_AGE_MS = 20 * 60 * 1000;
const STALE_SNAPSHOT_CLOSED_MAX_AGE_MS = 18 * 60 * 60 * 1000;
const DEFAULT_FETCH_TIMEOUT_MS = 12000;
const LIVE_SNAPSHOT_FETCH_TIMEOUT_MS = 18000;
const MARKET_OPEN_MINUTE_IST = 9 * 60;
const PRE_MARKET_END_MINUTE_IST = (9 * 60) + 15;
const LAST_LIVE_FETCH_MINUTE_IST = 16 * 60;
const MARKET_CLOSE_MINUTE_IST = (16 * 60) + 1;
const POST_MARKET_START_MINUTE_IST = MARKET_CLOSE_MINUTE_IST;
const runtimeConfig = window.RUNTIME_CONFIG || {};
const SUPABASE_URL = String(runtimeConfig.SUPABASE_URL || '').trim().replace(/\/$/, '');
const SUPABASE_PUBLISHABLE_KEY = String(runtimeConfig.SUPABASE_PUBLISHABLE_KEY || '').trim();
const LIVE_SNAPSHOT_BUCKET = String(runtimeConfig.LIVE_SNAPSHOT_BUCKET || '').trim();
const LIVE_SNAPSHOT_PATH = String(runtimeConfig.LIVE_SNAPSHOT_PATH || '').trim().replace(/^\/+/, '');
const DATA_BASE_URL = String(runtimeConfig.DATA_BASE_URL || '').trim().replace(/\/$/, '');
const NEWSLETTER_SUBSCRIBE_URL = String(runtimeConfig.NEWSLETTER_SUBSCRIBE_URL || '').trim() || (SUPABASE_URL ? `${SUPABASE_URL}/functions/v1/newsletter-subscribe` : '');

const encodeObjectPath = (objectPath) => objectPath.split('/').map((segment) => encodeURIComponent(segment)).join('/');
const LIVE_SNAPSHOT_PUBLIC_URL = SUPABASE_URL && LIVE_SNAPSHOT_BUCKET && LIVE_SNAPSHOT_PATH
  ? `${SUPABASE_URL}/storage/v1/object/public/${encodeURIComponent(LIVE_SNAPSHOT_BUCKET)}/${encodeObjectPath(LIVE_SNAPSHOT_PATH)}`
  : '';

const setText = (id, value) => {
  const element = document.getElementById(id);
  if (element) {
    element.textContent = value;
  }
};

const setHtml = (id, value) => {
  const element = document.getElementById(id);
  if (element) {
    element.innerHTML = value;
  }
};

const setDisplay = (id, visible) => {
  const element = document.getElementById(id);
  if (element) {
    element.style.display = visible ? '' : 'none';
  }
};

const setHidden = (id, hidden) => {
  const element = document.getElementById(id);
  if (element) {
    element.hidden = hidden;
  }
};

let realtimeRefreshTimer = null;
let aiRefreshTimer = null;
let marketActivityRows = [];
let lastNewsRailSnapshot = null;
let lastMarketTapeLoadAt = 0;
let lastMarketTapeMarkup = '';

const fetchWithTimeout = async (url, options = {}, timeoutMs = DEFAULT_FETCH_TIMEOUT_MS) => {
  const controller = new AbortController();
  const timeoutId = window.setTimeout(() => controller.abort(), timeoutMs);

  try {
    return await fetch(url, {
      ...options,
      signal: controller.signal,
    });
  } catch (error) {
    if (error?.name === 'AbortError') {
      throw new Error(`Request timed out after ${Math.round(timeoutMs / 1000)}s`);
    }
    throw error;
  } finally {
    window.clearTimeout(timeoutId);
  }
};

const loadJson = async (url, options = {}, timeoutMs = DEFAULT_FETCH_TIMEOUT_MS) => {
  const response = await fetchWithTimeout(url, options, timeoutMs);
  if (!response.ok) {
    throw new Error(`Failed to load data: ${response.status}`);
  }
  return response.json();
};

const loadText = async (url, options = {}, timeoutMs = DEFAULT_FETCH_TIMEOUT_MS) => {
  const response = await fetchWithTimeout(url, options, timeoutMs);
  if (!response.ok) {
    throw new Error(`Failed to load text: ${response.status}`);
  }
  return response.text();
};

const buildDataUrl = (path, { bust = false, source = 'auto' } = {}) => {
  const normalizedPath = String(path || '').replace(/^\/+/, '');
  const baseUrl = source === 'local'
    ? ''
    : (source === 'remote' ? DATA_BASE_URL : (DATA_BASE_URL || ''));
  const target = baseUrl ? `${baseUrl}/${normalizedPath}` : normalizedPath;
  if (!bust) {
    return target;
  }
  return `${target}${target.includes('?') ? '&' : '?'}t=${Date.now()}`;
};

const loadDataWithFallback = async (path, loader) => {
  const localUrl = buildDataUrl(path, { bust: true, source: 'local' });
  if (!DATA_BASE_URL) {
    return loader(localUrl, { cache: 'no-store' });
  }

  const remoteUrl = buildDataUrl(path, { bust: false, source: 'remote' });
  try {
    return await loader(remoteUrl, { cache: 'default' });
  } catch (error) {
    console.warn(`Remote data load failed for ${path}, falling back to local data.`, error);
    return loader(localUrl, { cache: 'no-store' });
  }
};

const loadJsonData = async (path) => loadDataWithFallback(path, loadJson);
const loadTextData = async (path) => loadDataWithFallback(path, loadText);
const loadLocalJsonData = async (path) => loadJson(buildDataUrl(path, { bust: true, source: 'local' }), { cache: 'no-store' });

const parseTimestampValue = (value) => {
  if (!value) {
    return null;
  }

  const date = parseFeedDate(value);
  if (date) {
    return date;
  }

  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
};

const getSnapshotTimestamp = (payload) => (
  payload?.fetchedAt
  || payload?.updatedAt
  || payload?.newsFeed?.updatedAt
  || payload?.marketTape?.updatedAt
  || payload?.generatedAt
  || payload?.contributors?.timestamp
  || payload?.marketStatus?.tradeDate
  || ''
);

// `now` is a parameter so the age and the session verdict in
// getSnapshotStaleness() are always read off the same instant.
const getSnapshotAgeMs = (payload, now = Date.now()) => {
  const date = parseTimestampValue(getSnapshotTimestamp(payload));
  return date ? Math.max(0, now - date.getTime()) : Number.POSITIVE_INFINITY;
};

const pickFresherSnapshot = (left, right) => {
  if (!left) return right;
  if (!right) return left;
  return getSnapshotAgeMs(left) <= getSnapshotAgeMs(right) ? left : right;
};

// A snapshot is stale once it is older than the current session allows. Returns
// the age and the limit so the caller can say how far behind it actually is.
const getSnapshotStaleness = (payload, date = new Date()) => {
  const ageMs = getSnapshotAgeMs(payload, date.getTime());
  const limitMs = getMarketSessionState(date).session === 'open'
    ? STALE_SNAPSHOT_OPEN_MAX_AGE_MS
    : STALE_SNAPSHOT_CLOSED_MAX_AGE_MS;
  return { ageMs, limitMs, isStale: ageMs > limitMs };
};

const formatAgeLabel = (ageMs) => {
  if (!Number.isFinite(ageMs)) return 'unknown age';
  const minutes = Math.floor(ageMs / 60000);
  if (minutes < 60) return `${minutes} min old`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m old`;
  return `${Math.floor(hours / 24)}d ${hours % 24}h old`;
};

const getIstClock = (date = new Date()) => {
  const formatter = new Intl.DateTimeFormat('en-GB', {
    timeZone: IST_TIMEZONE,
    weekday: 'short',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
  });
  const parts = Object.fromEntries(
    formatter.formatToParts(date)
      .filter((part) => part.type !== 'literal')
      .map((part) => [part.type, part.value]),
  );

  return {
    weekday: parts.weekday,
    minutes: Number(parts.hour || 0) * 60 + Number(parts.minute || 0),
  };
};

// data/nse-holidays.json is already fetched to draw the calendar, but the
// session label never consulted it, so a weekday holiday read as "Open" right
// through market hours -- and the page polled for a live snapshot all day
// against a market that never opened. Keyed on the IST calendar date, which is
// the one the exchange closes against.
const NSE_HOLIDAYS_BY_DATE = new Map();

const getIstDateKey = (date = new Date()) => new Intl.DateTimeFormat('en-CA', {
  timeZone: IST_TIMEZONE,
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
}).format(date);

// parseTradingDate is deliberately forgiving for the calendar: an unknown month
// gives indexOf -1 and an out-of-range day rolls over, so "32-Xyz-2026" becomes
// a perfectly valid 2026-01-01. The session label states a fact about today, so
// it parses strictly and drops anything that does not round-trip.
const parseHolidayDateKey = (value) => {
  const [day, month, year] = String(value || '').split('-');
  const monthIndex = MONTHS.indexOf(month);
  const dayNumber = Number(day);
  const yearNumber = Number(year);
  if (monthIndex < 0 || !Number.isInteger(dayNumber) || !Number.isInteger(yearNumber)) {
    return null;
  }

  const date = new Date(yearNumber, monthIndex, dayNumber);
  if (date.getFullYear() !== yearNumber || date.getMonth() !== monthIndex || date.getDate() !== dayNumber) {
    return null;
  }

  return toDateKey(date);
};

const registerNseHolidays = (payload) => {
  const records = extractHolidayRecords(payload);
  if (!records.length) {
    return;
  }

  // Built aside and swapped in only once it holds something usable: a payload
  // whose rows all fail to parse must leave the previous list standing rather
  // than empty the register and quietly put the page back to reporting "Open".
  const parsed = new Map();
  records.forEach((record) => {
    const key = parseHolidayDateKey(record?.tradingDate);
    if (!key) {
      return;
    }
    parsed.set(key, record?.description || 'Trading holiday');
  });

  if (!parsed.size) {
    console.warn('Holiday payload carried no parseable dates; keeping the previous list.');
    return;
  }

  NSE_HOLIDAYS_BY_DATE.clear();
  parsed.forEach((description, key) => NSE_HOLIDAYS_BY_DATE.set(key, description));
};

const getNseHoliday = (date = new Date()) => NSE_HOLIDAYS_BY_DATE.get(getIstDateKey(date)) || null;

const getMarketSessionState = (date = new Date()) => {
  const { weekday, minutes } = getIstClock(date);
  if (weekday === 'Sat' || weekday === 'Sun') {
    return { session: 'closed', canFetchLiveSnapshot: false };
  }

  // Before the holiday payload lands the register is empty, so this falls back
  // to weekday and clock -- the old behaviour, not a wrong answer asserted.
  const holiday = getNseHoliday(date);
  if (holiday) {
    return { session: 'closed', canFetchLiveSnapshot: false, holiday };
  }

  if (minutes < MARKET_OPEN_MINUTE_IST || minutes >= MARKET_CLOSE_MINUTE_IST) {
    return { session: 'closed', canFetchLiveSnapshot: false };
  }

  if (minutes < PRE_MARKET_END_MINUTE_IST) {
    return { session: 'pre-market', canFetchLiveSnapshot: true };
  }

  if (minutes < POST_MARKET_START_MINUTE_IST) {
    return {
      session: 'open',
      canFetchLiveSnapshot: minutes <= LAST_LIVE_FETCH_MINUTE_IST,
    };
  }

  return { session: 'post-market', canFetchLiveSnapshot: false };
};

const getMarketSessionLabel = (state) => {
  if (!state) return '-';
  if (state.holiday) return 'Holiday';
  if (state.session === 'pre-market') return 'Pre-Market';
  if (state.session === 'open') return 'Open';
  if (state.session === 'post-market') return 'Post-Market';
  return 'Closed';
};

const isRealtimeRefreshWindow = (date = new Date()) => getMarketSessionState(date).canFetchLiveSnapshot;

const fetchAiAnalysis = async () => loadJsonData('data/ai-analysis.json');
const fetchLegacyNewsRailSnapshot = async () => loadJsonData('data/news-feed.json');
const fetchMarketActivityHistory = async () => loadTextData('data/market-activity-history.csv');
const hasContributorRows = (payload) => (
  Array.isArray(payload?.contributors?.data) && payload.contributors.data.length > 1
);

// Two writers, two copies: the edge function owns the Supabase object, the
// GitHub Actions job commits data/live-snapshot.json. Either can stall while
// the other keeps running, so take the fresher of the two rather than whichever
// responds -- the old code returned Supabase's copy whenever the fetch merely
// succeeded, and on 4-Dec that meant serving 3-Dec's close all session.
// A copy without constituent rows loses to one that has them even if it is
// newer, since a row-less snapshot blanks the contributors table outright.
const fetchLiveSnapshotCache = async ({ preferLive = false } = {}) => {
  const [remote, local] = await Promise.all([
    LIVE_SNAPSHOT_PUBLIC_URL
      ? loadJson(LIVE_SNAPSHOT_PUBLIC_URL, { cache: 'default' }, LIVE_SNAPSHOT_FETCH_TIMEOUT_MS)
        .catch((error) => {
          console.warn('Public live snapshot load failed, falling back to local snapshot.', error);
          return null;
        })
      : Promise.resolve(null),
    loadLocalJsonData('data/live-snapshot.json').catch((error) => {
      console.warn('Local live snapshot load failed.', error);
      return null;
    }),
  ]);

  if (!remote) return local;
  if (!local) return remote;

  const remoteHasRows = hasContributorRows(remote);
  const localHasRows = hasContributorRows(local);
  if (remoteHasRows !== localHasRows) return remoteHasRows ? remote : local;
  return pickFresherSnapshot(remote, local);
};
const fetchHolidaySnapshot = async () => loadJsonData('data/nse-holidays.json');

const parseFeedDate = (value) => {
  if (!value) return null;
  const rawValue = String(value).trim();
  if (!rawValue) return null;

  // RSS feeds sometimes omit timezone info; treat those timestamps as UTC.
  const normalizedValue = /(?:z|[+-]\d{2}:?\d{2}|gmt|utc)$/i.test(rawValue)
    ? rawValue
    : rawValue.replace(' ', 'T') + 'Z';

  const date = new Date(normalizedValue);
  return Number.isNaN(date.getTime()) ? null : date;
};

const toIstLabel = (value) => {
  if (!value) return '-';
  const date = parseFeedDate(value);
  return !date ? value : new Intl.DateTimeFormat('en-IN', {
    timeZone: IST_TIMEZONE,
    day: '2-digit',
    month: 'short',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: true,
  }).format(date).replace(',', '') + ' IST';
};

// NSE publishes a list per segment. CM is the cash market the session label
// tracks; FO is the fallback because the two share every full-day closure.
const extractHolidayRecords = (payload) => {
  const rawHolidays = payload?.holidays || payload || {};
  if (!rawHolidays || typeof rawHolidays !== 'object') {
    return [];
  }

  return Array.isArray(rawHolidays.CM)
    ? rawHolidays.CM
    : Array.isArray(rawHolidays.FO)
      ? rawHolidays.FO
      : Object.values(rawHolidays).find(Array.isArray) || [];
};

const normalizeCachedHolidayPayload = (payload) => {
  if (payload?.months && Array.isArray(payload.months)) {
    return payload;
  }

  const records = extractHolidayRecords(payload);
  const normalized = normalizeHolidayPayload(records);
  if (payload?.updatedAt) {
    normalized.updatedAt = payload.updatedAt;
  }
  return normalized;
};

const cleanHeadlineTitle = (title, source) => {
  const suffix = ` - ${source}`;
  return title.endsWith(suffix) ? title.slice(0, -suffix.length).trim() : title.trim();
};

const loadAiData = async () => {
  const aiResult = await fetchAiAnalysis();
  renderAiSection(aiResult);
};

const hasEmbeddedNewsRail = (payload) => (
  Array.isArray(payload?.newsFeed?.items)
  || Array.isArray(payload?.marketTape?.items)
);

const hasNewsFeedItems = (payload) => Array.isArray(payload?.newsFeed?.items) && payload.newsFeed.items.length > 0;

const hasMarketTapeItems = (payload) => Array.isArray(payload?.marketTape?.items) && payload.marketTape.items.length > 0;

// Upstream RSS fetches fail intermittently and the rail re-renders every 60s,
// so a single empty payload used to blank the headlines outright. Keep showing
// the last copy that had items -- its own timestamp makes the staleness plain.
const mergeNewsRailSnapshot = (payload) => ({
  marketTape: hasMarketTapeItems(payload)
    ? payload.marketTape
    : (lastNewsRailSnapshot?.marketTape || payload?.marketTape || {}),
  newsFeed: hasNewsFeedItems(payload)
    ? payload.newsFeed
    : (lastNewsRailSnapshot?.newsFeed || payload?.newsFeed || {}),
});

const cacheNewsRailSnapshot = (payload) => {
  if (!payload) {
    return;
  }

  if (hasMarketTapeItems(payload) || hasNewsFeedItems(payload)) {
    lastNewsRailSnapshot = {
      marketTape: payload.marketTape || {},
      newsFeed: payload.newsFeed || {},
    };
  }
};

const resolveNewsRailSnapshot = async (snapshotPayload) => {
  if (hasEmbeddedNewsRail(snapshotPayload)) {
    return {
      marketTape: snapshotPayload.marketTape || {},
      newsFeed: snapshotPayload.newsFeed || {},
    };
  }

  return await fetchLegacyNewsRailSnapshot();
};

const renderNewsRailSnapshot = (payload) => {
  const mergedSnapshot = mergeNewsRailSnapshot(payload);
  const marketTape = mergedSnapshot.marketTape || {};
  const newsFeed = mergedSnapshot.newsFeed || {};

  try {
    if (hasMarketTapeItems(mergedSnapshot)) {
      setText('marketTapeStamp', formatDateTime(marketTape.updatedAt) || '-');
      renderMarketTape(marketTape.items || []);
    } else {
      renderMarketTapeError('World markets are waiting for the next successful refresh.');
    }
  } catch (error) {
    console.error('Market tape render failed', error);
    renderMarketTapeError(error?.message || 'Market tape render failed.');
  }

  try {
    if (hasNewsFeedItems(mergedSnapshot)) {
      renderNewsFeed(newsFeed);
      setText('newsFeedStamp', newsFeed.updatedAtLabel || formatDateTime(newsFeed.updatedAt));
      setText('newsFeedMeta', '');
      setHidden('newsFeedMeta', true);
    } else {
      renderHeadlineError('Headlines are waiting for the next successful refresh.');
    }
  } catch (error) {
    console.error('Headline render failed', error);
    renderHeadlineError(error?.message || 'Headline rail render failed.');
  }

  cacheNewsRailSnapshot(mergedSnapshot);
};

const getPrimarySnapshot = async ({ preferLive = false } = {}) => {
  return await fetchLiveSnapshotCache({ preferLive });
};

const loadRealtimeData = async ({ preferLive = false } = {}) => {
  const [liveResult, holidaysResult, marketActivityResult] = await Promise.allSettled([
    getPrimarySnapshot({ preferLive }),
    fetchHolidaySnapshot(),
    fetchMarketActivityHistory(),
  ]);

  // Ahead of the live render below, which stamps the session label. All three
  // payloads have already settled here, so there is no race to lose -- doing
  // this in the holiday block further down would leave the first paint saying
  // "Open" until the next refresh corrected it.
  if (holidaysResult.status === 'fulfilled') {
    try {
      registerNseHolidays(holidaysResult.value);
    } catch (error) {
      console.warn('Holiday registration failed; session falls back to weekday and clock.', error);
    }
  }

  if (liveResult.status === 'fulfilled') {
    try {
      const newsRailSnapshot = await resolveNewsRailSnapshot(liveResult.value);
      const shouldRefreshMarketTape = preferLive || !lastMarketTapeLoadAt || (Date.now() - lastMarketTapeLoadAt) >= MARKET_TAPE_REFRESH_MS;
      renderNewsRailSnapshot(
        shouldRefreshMarketTape
          ? newsRailSnapshot
          : { marketTape: lastNewsRailSnapshot?.marketTape || newsRailSnapshot?.marketTape || {},
              newsFeed: newsRailSnapshot?.newsFeed || {} },
      );
      if (shouldRefreshMarketTape && hasMarketTapeItems(newsRailSnapshot)) {
        lastMarketTapeLoadAt = Date.now();
      }
    } catch (error) {
      console.error('News rail render failed', error);
      renderNewsRailSnapshot({});
    }

    try {
      renderLiveSections(normalizeLiveSnapshot(liveResult.value));
    } catch (error) {
      console.error('Live render failed', error);
      renderLiveError(error?.message || 'Live market render failed.');
    }
  } else {
    console.error('Live snapshot fetch failed', liveResult.reason);
    renderNewsRailSnapshot({});
    renderLiveError(liveResult.reason?.message || 'Live market refresh failed.');
  }

  if (marketActivityResult.status === 'fulfilled') {
    try {
      renderMarketActivitySection(normalizeMarketActivityHistory(marketActivityResult.value));
    } catch (error) {
      console.error('Market activity render failed', error);
      renderMarketActivityError(error?.message || 'Market activity render failed.');
    }
  } else {
    renderMarketActivityError(marketActivityResult.reason?.message || 'Market activity refresh failed.');
  }

  if (holidaysResult.status === 'fulfilled') {
    try {
      renderHolidayCalendar(normalizeCachedHolidayPayload(holidaysResult.value));
    } catch (error) {
      console.error('Holiday render failed', error);
      renderHolidayError(error?.message || 'Holiday calendar render failed.');
    }
  } else {
    renderHolidayError(holidaysResult.reason?.message || 'Holiday calendar refresh failed.');
  }

};

const renderAiError = (message) => {
  setText('aiAnalysisStamp', 'AI refresh pending');
  document.getElementById('aiSummaryText').innerHTML = `<p>${escapeHtml(message)}</p>`;
  renderMetricGrid('aiSummary', [
    { label: 'Agent', value: '-' },
    { label: 'Model', value: '-' },
    { label: 'Bias', value: '-' },
    { label: 'Status', value: 'Error', tone: 'negative' },
  ]);
  renderChipList('aiKeyLevels', []);
  renderChipList('aiWatchlist', []);
  setDisplay('aiKeyLevelsBlock', false);
  setDisplay('aiWatchlistBlock', false);
};

const renderMarketTapeError = (message) => {
  setText('marketTapeStamp', 'Market tape refresh pending');
  setText('marketTapeMeta', message);
  setText('marketTapeHighlights', 'Top Movements: Waiting for world markets.');
  document.getElementById('marketTape').innerHTML = `<p>${message}</p>`;
};

const renderHeadlineError = (message) => {
  setText('newsFeedStamp', 'Headline refresh pending');
  setText('newsFeedMeta', message);
  setHidden('newsFeedMeta', false);
  document.getElementById('newsFeedList').innerHTML = `<li class="news-feed-item">${message}</li>`;
};

const emphasizeAgentHeadings = (value) => String(value || '')
  .replace(/^Nifty Analysis Agent$/gm, '**Nifty Analysis Agent**')
  .replace(/^Nifty Flow Agent$/gm, '**Nifty Flow Agent**')
  .replace(/^Aggregator Agent$/gm, '**Aggregator Agent**');

const renderHolidayError = (message) => {
  setText('holidayMeta', message);
  document.getElementById('holidayCalendarGrid').innerHTML = `<p>${message}</p>`;
};

const renderMarketActivityError = (message) => {
  setText('heroMarketCap', '-');
  ['optionChainMarketCapChart', 'optionChainTradedValueChart', 'optionChainFiiDiiChart'].forEach((id) => {
    const el = document.getElementById(id);
    if (el) el.innerHTML = `<p>${message}</p>`;
  });
  ['optionChainMarketCapLegend', 'optionChainTradedValueLegend', 'optionChainFiiDiiLegend'].forEach((id) => {
    const el = document.getElementById(id);
    if (el) el.innerHTML = '';
  });
};

const renderLiveError = (message) => {
  setText('generatedAt', 'Live refresh pending');
  setText('heroSpot', '-');
  setText('heroExpiry', '-');
  setText('heroTopContributor', '-');
  setText('heroLowestIv', '-');
  setText('heroTradedValue', '-');
  setText('heroMarketCap', '-');
  setText('heroBreadth', '-');
  setHtml('heroSignalNote', `${message} See <a href="#open-interest">Market Capitalization</a> for details.`);
  setText('contributorsStamp', 'Live refresh pending');
  setText('openInterestStamp', 'Live refresh pending');
  setText('blackScholesStamp', 'Live refresh pending');
  setText('lowIvStamp', 'Live refresh pending');
  setText('openInterestPositioningNote', message);
  setText('openInterestSignalNote', message);
  document.getElementById('contributorsRows').innerHTML = `<tr><td colspan="5">${message}</td></tr>`;
  document.getElementById('blackScholesRows').innerHTML = `<tr><td colspan="7">${message}</td></tr>`;
  document.getElementById('lowIvRows').innerHTML = `<tr><td colspan="6">${message}</td></tr>`;
  document.getElementById('oiChart').innerHTML = `<p>${message}</p>`;
  document.getElementById('bidAskChart').innerHTML = `<p>${message}</p>`;
};

const escapeFinbert = (text) => String(text == null ? '' : text)
  .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

const renderFinbertSection = (finbert) => {
  const hasData = finbert && Array.isArray(finbert.headlines) && finbert.headlines.length > 0;
  setDisplay('aiFinbertBlock', hasData);
  if (!hasData) {
    setText('openInterestFinbertNote', 'News sentiment: awaiting next refresh.');
    return;
  }
  const arrow = (label) => (label === 'positive' ? '▲' : label === 'negative' ? '▼' : '■');
  // The pipeline falls back to a word list when FinBERT is unreachable.
  setText('aiFinbertTitle', finbert.engine === 'FinBERT' ? 'News Sentiment (FinBERT)' : 'News Sentiment (keyword-based)');
  setText('aiFinbertNote', finbert.note || finbert.bias || '');
  setText('aiFinbertText', finbert.analysis || '');
  renderChipList('aiFinbertHeadlines', finbert.headlines.map((item) =>
    `${arrow(item.label)} ${escapeFinbert(item.sentiment || item.label)} — ${escapeFinbert(item.title)}`));
  setText('openInterestFinbertNote', `News sentiment: ${finbert.note || finbert.bias || '-'}.`);
};

const renderAiSection = (aiAnalysis) => {
  setText('aiAnalysisStamp', formatDateTime(aiAnalysis.generatedAt) || '-');
  renderMetricGrid('aiSummary', [
    { label: 'Agent', value: aiAnalysis.agent || 'ADK Multi-Agent' },
    { label: 'Model', value: aiAnalysis.model || '-' },
    { label: 'Bias', value: aiAnalysis.bias || '-' },
    { label: 'Status', value: aiAnalysis.status || '-', tone: aiAnalysis.status === 'ok' ? 'positive' : '' },
  ]);

  document.getElementById('aiSummaryText').innerHTML = renderMarkdown(emphasizeAgentHeadings(aiAnalysis.summary || 'AI analysis is pending for the next refresh.'));
  renderChipList('aiKeyLevels', aiAnalysis.keyLevels || []);
  renderChipList('aiWatchlist', aiAnalysis.watchlist || []);
  setDisplay('aiKeyLevelsBlock', (aiAnalysis.keyLevels || []).length > 0);
  setDisplay('aiWatchlistBlock', (aiAnalysis.watchlist || []).length > 0);
  renderFinbertSection(aiAnalysis.finbert);
};

const renderLiveSections = (snapshot) => {
  const contributors = snapshot.contributors;
  const openInterest = snapshot.openInterest;
  const blackScholes = snapshot.blackScholes;
  const lowIv = snapshot.lowIV;
  const indexSummary = snapshot.indexSummary;
  const signedChangeValue = signed(indexSummary.percentChange);
  const dayRangeLabel = indexSummary.low > 0 || indexSummary.high > 0
    ? `${formatNumber(indexSummary.low)} - ${formatNumber(indexSummary.high)}`
    : '-';

  // Never present a stalled snapshot as a live refresh: name the time the data
  // actually comes from and how far behind it is.
  const staleness = getSnapshotStaleness({ fetchedAt: snapshot.sourceFetchedAt });
  const generatedLabel = formatDateTime(snapshot.fetchedAt);
  setText('generatedAt', staleness.isStale
    ? `${generatedLabel} - stale, ${formatAgeLabel(staleness.ageMs)}`
    : generatedLabel);
  const generatedNode = document.getElementById('generatedAt');
  if (generatedNode) generatedNode.classList.toggle('negative', staleness.isStale);
  setText('heroSpot', formatNumber(indexSummary.last));
  setText('heroExpiry', indexSummary.marketStatusLabel);
  setText('heroTopContributor', `${signedChangeValue}%`);
  setText('heroLowestIv', dayRangeLabel);
  setText('heroTradedValue', indexSummary.tradedValueCrores > 0 ? `${formatNumber(indexSummary.tradedValueCrores)} Cr` : '-');
  setText('heroBreadth', `${contributors.advances} / ${contributors.declines}`);
  if (snapshot.vix) {
    const vixTone = snapshot.vix.last >= 20 ? 'negative' : snapshot.vix.last <= 13 ? 'positive' : '';
    setHtml('heroVix', `<span class="${vixTone}">${formatNumber(snapshot.vix.last)}</span>`);
  }
  if (openInterest.pcr > 0) {
    const pcrLabel = openInterest.pcr > 1.2 ? 'Bullish' : openInterest.pcr < 0.8 ? 'Bearish' : 'Neutral';
    const pcrTone = openInterest.pcr > 1.2 ? 'positive' : openInterest.pcr < 0.8 ? 'negative' : '';
    setHtml('heroPcr', `<span class="${pcrTone}">${openInterest.pcr.toFixed(2)} (${pcrLabel})</span>`);
  }
  setHtml('heroSignalNote', `${openInterest.signals.divergenceSummary}. Resting sell interest: ${openInterest.signals.pressureLabel}. See <a href="#open-interest">Market Capitalization</a> for details.`);
  setText('contributorsStamp', contributors.timestamp || '-');
  setText('openInterestStamp', openInterest.timestamp || '-');
  setText('blackScholesStamp', blackScholes.timestamp || '-');
  setText('lowIvStamp', lowIv.timestamp || '-');

  renderMetricGrid('contributorsSummary', [
    { label: 'Nifty Last', value: formatNumber(contributors.lastPrice) },
    { label: 'Adv / Dec', value: `${contributors.advances} / ${contributors.declines}` },
    { label: 'Tracked Stocks', value: contributors.rows.length ? String(contributors.rows.length) : '-' },
  ]);

  renderMetricGrid('openInterestSummary', [
    { label: 'Spot', value: formatNumber(openInterest.spot) },
    { label: 'Expiry', value: openInterest.expiry || '-' },
    { label: 'Net Positioning Δ', value: signed(openInterest.positioning.netPositioningChange), tone: tone(openInterest.positioning.netPositioningChange) },
    { label: 'Calls Resting (touch)', value: restingLabel(openInterest.positioning.restingCallRupees) },
    { label: 'Puts Resting (touch)', value: restingLabel(openInterest.positioning.restingPutRupees) },
    { label: 'IV Skew', value: `${signed(openInterest.positioning.ivSkew)}%`, tone: tone(openInterest.positioning.ivSkew) },
    { label: 'Strongest Shift', value: openInterest.positioning.strongestShiftLabel },
    { label: 'Divergence Score', value: String(openInterest.signals.divergenceScore), tone: openInterest.signals.divergenceScore > 0 ? 'negative' : '' },
    { label: 'Resting Sell Interest', value: openInterest.signals.pressureLabel, tone: openInterest.signals.pressureTone },
  ]);

  setText('openInterestPositioningNote', openInterest.positioning.note);
  setText('openInterestSignalNote', openInterest.signals.note);

  renderMetricGrid('blackScholesSummary', [
    { label: 'Spot', value: formatNumber(blackScholes.spot) },
    { label: 'Expiry', value: blackScholes.expiry || '-' },
    { label: 'Avg Call Gap', value: signed(averageGap(blackScholes.rows, 'call')), tone: tone(averageGap(blackScholes.rows, 'call')) },
    { label: 'Avg Put Gap', value: signed(averageGap(blackScholes.rows, 'put')), tone: tone(averageGap(blackScholes.rows, 'put')) },
  ]);

  document.getElementById('contributorsRows').innerHTML = contributors.rows.length
    ? contributors.rows.map((row) => `
    <tr style="${rowColors(row.pChange)}">
      <td>${row.symbol}</td>
      <td>${formatNumber(row.last)}</td>
      <td class="${tone(row.pChange)}">${signed(row.pChange)}%</td>
      <td>${row.previousClose > 0 ? formatNumber(row.previousClose) : '-'}</td>
      <td>${row.open > 0 ? formatNumber(row.open) : '-'}</td>
      <td>${row.dayHigh > 0 ? formatNumber(row.dayHigh) : '-'}</td>
      <td>${row.dayLow > 0 ? formatNumber(row.dayLow) : '-'}</td>
    </tr>
  `).join('')
    : '<tr><td colspan="7" style="text-align:center;padding:12px;color:#888;">Constituent data pending — refreshes during market hours.</td></tr>';

  document.getElementById('blackScholesRows').innerHTML = blackScholes.rows.map((row) => `
    <tr>
      <td>${row.strikePrice}</td>
      <td>${formatNumber(row.call.marketPrice)}</td>
      <td class="${tone(row.call.marketPrice - row.call.bsValue)}">${formatNumber(row.call.bsValue)}</td>
      <td>${formatNumber(row.put.marketPrice)}</td>
      <td class="${tone(row.put.marketPrice - row.put.bsValue)}">${formatNumber(row.put.bsValue)}</td>
      <td>${formatNumber(row.call.iv)}%</td>
      <td>${formatNumber(row.put.iv)}%</td>
    </tr>
  `).join('');

  renderLowIv(lowIv, lowIv.defaultExpiry);

  renderBarChart('oiChart', openInterest.strikes, ({ strikePrice, callOIChange, putOIChange }) => ({
    label: String(strikePrice),
    valueA: callOIChange,
    valueB: putOIChange,
    colorA: '#1f8f6b',
    colorB: '#b94a48',
    labelA: 'Call ΔOI',
    labelB: 'Put ΔOI',
  }), 'oiLegend', 'Net OI Change by Strike');

  renderBarChart('bidAskChart', openInterest.strikes, ({ strikePrice, callBidAsk, putBidAsk }) => ({
    label: String(strikePrice),
    valueA: callBidAsk,
    valueB: putBidAsk,
    colorA: '#0f4c5c',
    colorB: '#b47b19',
    labelA: 'Call Buy-Sell (touch)',
    labelB: 'Put Buy-Sell (touch)',
  }), 'bidAskLegend', 'Buy Minus Sell by Strike');

  bindChartExpansion();
};

const OPTION_CHAIN_MARKET_CAP_SERIES = [
  { key: 'marketCapCrores', label: 'Market Cap (Cr)', color: '#b94a48' },
];

const OPTION_CHAIN_TRADED_VALUE_SERIES = [
  { key: 'tradedValueCrores', label: 'Traded Value (Cr)', color: '#0f4c5c' },
];

const OPTION_CHAIN_FII_DII_SERIES = [
  { key: 'fiiNetCrores', label: 'FII Net (Cr)', color: '#b47b19' },
  { key: 'diiNetCrores', label: 'DII Net (Cr)', color: '#7a4cc2' },
];

const renderMarketActivitySection = (rows) => {
  marketActivityRows = rows;
  const latest = rows[rows.length - 1];
  setText('heroMarketCap', formatNumber(latest.totalMarketCapitalisationCrores));
  renderOptionChainMarketActivity();
};

const renderOptionChainMarketActivity = () => {
  if (!marketActivityRows.length) {
    return;
  }

  const rows = marketActivityRows
    .map((row) => ({
      date: row.date,
      fiiDiiDate: row.fiiDiiDate,
      marketCapCrores: parseNumber(row.totalMarketCapitalisationCrores),
      tradedValueCrores: parseNumber(row.tradedValueCrores),
      ffmcCrores: parseNumber(row.ffmcCrores),
      fiiNetCrores: parseNumber(row.fiiNetCrores),
      diiNetCrores: parseNumber(row.diiNetCrores),
    }))
    .slice(-22);

  if (!rows.length) {
    renderMarketActivityError('No option-chain market activity history available.');
    return;
  }

  // Market Cap — baseline near observed min so small daily moves are visible
  const mktCapValues = rows.map((r) => r.marketCapCrores).filter(Boolean);
  const minMktCap = mktCapValues.length > 1 ? Math.min(...mktCapValues) * 0.992 : 0;

  renderGroupedSeriesChart(
    'optionChainMarketCapChart',
    rows,
    (row, idx) => ({
      label: formatArchiveDateLabel(row.date),
      series: OPTION_CHAIN_MARKET_CAP_SERIES.map((series) => {
        const value = parseNumber(row[series.key]);
        const prev = idx > 0 ? parseNumber(rows[idx - 1][series.key]) : null;
        const delta = prev != null ? value - prev : null;
        const deltaStr = delta != null
          ? `  ${delta >= 0 ? '▲' : '▼'} ${formatCroresValueLabel(Math.abs(delta))}`
          : '';
        return {
          value,
          color: series.color,
          label: series.label,
          tooltip: `${formatArchiveDateLabel(row.date)} — ${formatCroresValueLabel(value)}${deltaStr}`,
        };
      }),
    }),
    'optionChainMarketCapLegend',
    'Daily Market Cap',
    false,
    { axisFormatter: formatCroresAxisCompact, tooltipFormatter: formatCroresValueLabel, minBaseline: minMktCap },
  );

  // Traded Value — always positive; separate axis so scale isn't squashed by FII/DII negatives
  renderGroupedSeriesChart(
    'optionChainTradedValueChart',
    rows,
    (row, idx) => ({
      label: formatArchiveDateLabel(row.date),
      series: OPTION_CHAIN_TRADED_VALUE_SERIES.map((series) => {
        const value = parseNumber(row[series.key]);
        const prev = idx > 0 ? parseNumber(rows[idx - 1][series.key]) : null;
        const delta = prev != null ? value - prev : null;
        const deltaStr = delta != null
          ? `  ${delta >= 0 ? '▲' : '▼'} ${formatCroresValueLabel(Math.abs(delta))}`
          : '';
        return {
          value,
          color: series.color,
          label: series.label,
          tooltip: `${formatArchiveDateLabel(row.date)} — ${formatCroresValueLabel(value)}${deltaStr}`,
        };
      }),
    }),
    'optionChainTradedValueLegend',
    'Daily Traded Value',
    false,
    { axisFormatter: formatCroresAxisCompact, tooltipFormatter: formatCroresValueLabel },
  );

  // FII / DII Flows — signed chart, can go negative.
  // Label from fiiDiiDate, not date: NSE publishes flows only after the close,
  // so the row collected on day X carries day X-1's figures. Labelling by date
  // showed every bar a trading session late, and more after a long weekend.
  // One bar per trade date. While NSE was late publishing, a run stored the
  // previous session's flows under its own collection date, so two rows carried
  // the same fiiDiiDate and the chart drew that day twice with identical values
  // -- 02-Dec-2026, and three times in May. The writer no longer creates these,
  // and keeping the first occurrence renders the history already on disk
  // correctly without rewriting it. Rows carrying no flow date are dropped
  // rather than falling back to their collection date, which is what put a
  // session's bar under the wrong day in the first place.
  const seenFiiDiiDates = new Set();
  const fiiDiiRows = rows.filter((row) => {
    const tradeDate = String(row.fiiDiiDate || '').trim();
    if (!tradeDate || seenFiiDiiDates.has(tradeDate)) {
      return false;
    }
    seenFiiDiiDates.add(tradeDate);
    return true;
  });

  renderGroupedSeriesChart(
    'optionChainFiiDiiChart',
    fiiDiiRows,
    (row) => ({
      label: formatArchiveDateLabel(row.fiiDiiDate),
      series: OPTION_CHAIN_FII_DII_SERIES.map((series) => ({
        value: parseNumber(row[series.key]),
        color: series.color,
        label: series.label,
      })),
    }),
    'optionChainFiiDiiLegend',
    'Daily FII / DII Flows',
    false,
    { axisFormatter: formatAxisValueCompact, tooltipFormatter: formatCroresValueLabel },
  );
};

const normalizeVix = (payload) => {
  if (!payload) return null;
  const last = parseNumber(payload.last);
  if (!last) return null;
  return {
    last,
    change: parseNumber(payload.change),
    percentChange: parseNumber(payload.percentChange),
  };
};

const normalizeLiveSnapshot = (payload) => {
  const contributors = normalizeContributors(payload.contributors || {});
  const fiiDii = normalizeFiiDii(payload.fiiDii || {});
  const openInterest = extractOpenInterest(payload.optionChain || {});
  const blackScholes = buildBlackScholes(openInterest);
  const lowIV = buildLowIv(payload.optionChain || {});
  const indexSummary = normalizeIndexSummary(payload);
  const vix = normalizeVix(payload.vix || null);
  openInterest.signals = buildOpenInterestSignals({ openInterest, contributors, fiiDii, indexSummary });

  return {
    fetchedAt: payload.fetchedAt || new Date().toISOString(),
    // The source's own stamp, never defaulted -- the line above falls back to
    // the clock, which would make an undated snapshot look brand new.
    sourceFetchedAt: payload.fetchedAt || '',
    contributors,
    fiiDii,
    openInterest,
    blackScholes,
    lowIV,
    indexSummary,
    vix,
  };
};

const normalizeIndexSummary = (payload) => {
  const contributorsPayload = payload.contributors || {};
  const metadata = contributorsPayload.metadata || buildIndexMetadataFallback(contributorsPayload);
  const marketStatus = payload.marketStatus || buildMarketStatusFallback(contributorsPayload);

  return {
    last: parseNumber(metadata.last),
    open: parseNumber(metadata.open),
    high: parseNumber(metadata.high),
    low: parseNumber(metadata.low),
    previousClose: parseNumber(metadata.previousClose),
    change: parseNumber(metadata.change || marketStatus.variation),
    percentChange: parseNumber(metadata.percChange || marketStatus.percentChange),
    tradedValueCrores: parseNumber(metadata.totalTradedValue) / 10000000,
    totalTradedVolume: parseNumber(metadata.totalTradedVolume),
    ffmc: parseNumber(metadata.ffmc_sum),
    marketStatusLabel: getMarketSessionLabel(getMarketSessionState()),
    marketStatus,
  };
};

const buildIndexMetadataFallback = (contributorsPayload) => {
  const rows = Array.isArray(contributorsPayload.data) ? contributorsPayload.data : [];
  const niftyRow = rows.find((item) => item.symbol === 'NIFTY 50') || rows[0] || {};
  return {
    indexName: contributorsPayload.name || niftyRow.symbol || 'NIFTY 50',
    open: niftyRow.open,
    high: niftyRow.dayHigh,
    low: niftyRow.dayLow,
    previousClose: niftyRow.previousClose,
    last: niftyRow.lastPrice,
    percChange: niftyRow.pChange,
    change: niftyRow.change,
    totalTradedVolume: niftyRow.totalTradedVolume,
    totalTradedValue: niftyRow.totalTradedValue,
    ffmc_sum: niftyRow.ffmc,
    timeVal: contributorsPayload.timestamp || niftyRow.lastUpdateTime || '',
  };
};

const buildMarketStatusFallback = (contributorsPayload) => {
  const rows = Array.isArray(contributorsPayload.data) ? contributorsPayload.data : [];
  const niftyRow = rows.find((item) => item.symbol === 'NIFTY 50') || rows[0] || {};
  return {
    market: 'Capital Market',
    marketStatus: getMarketSessionLabel(getMarketSessionState()),
    tradeDate: contributorsPayload.timestamp || niftyRow.lastUpdateTime || '',
    index: contributorsPayload.name || niftyRow.symbol || 'NIFTY 50',
    last: parseNumber(niftyRow.lastPrice),
    variation: parseNumber(niftyRow.change),
    percentChange: parseNumber(niftyRow.pChange),
  };
};

const normalizeMarketActivityHistory = (csvText) => {
  const lines = String(csvText || '').split(/\r?\n/).filter(Boolean);
  if (lines.length < 2) {
    throw new Error('No market activity history available.');
  }

  const [headerLine, ...dataLines] = lines;
  const headers = parseCsvLine(headerLine);
  const rows = dataLines.map((line) => {
    const values = parseCsvLine(line);
    return Object.fromEntries(headers.map((header, index) => [header, values[index] || '']));
  }).map((row) => ({
    ...row,
    tradedValueCrores: parseNumber(row.tradedValueCrores),
    tradedQuantityLakhs: parseNumber(row.tradedQuantityLakhs),
    numberOfTrades: parseNumber(row.numberOfTrades),
    totalMarketCapitalisationCrores: parseNumber(row.totalMarketCapitalisationCrores),
    ffmcCrores: parseNumber(row.ffmcCrores),
    fiiNetCrores: parseNumber(row.fiiNetCrores),
    diiNetCrores: parseNumber(row.diiNetCrores),
  })).filter((row) => row.date);

  if (!rows.length) {
    throw new Error('No market activity rows available.');
  }

  return rows;
};

const normalizeIndexSummaryHistory = (csvText) => {
  const lines = String(csvText || '').split(/\r?\n/).filter(Boolean);
  if (lines.length < 2) {
    throw new Error('No index summary history available.');
  }

  const [headerLine, ...dataLines] = lines;
  const headers = parseCsvLine(headerLine);
  const rows = dataLines.map((line) => {
    const values = parseCsvLine(line);
    return Object.fromEntries(headers.map((header, index) => [header, values[index] || '']));
  }).map((row) => ({
    ...row,
    last: parseNumber(row.last),
    open: parseNumber(row.open),
    high: parseNumber(row.high),
    low: parseNumber(row.low),
    previousClose: parseNumber(row.previousClose),
    change: parseNumber(row.change),
    percentChange: parseNumber(row.percentChange),
    totalTradedValue: parseNumber(row.totalTradedValue),
    totalTradedValueCrores: parseNumber(row.totalTradedValue) / 10000000,
    totalTradedVolume: parseNumber(row.totalTradedVolume),
    ffmcSum: parseNumber(row.ffmcSum),
  })).filter((row) => row.date);

  if (!rows.length) {
    throw new Error('No index summary history rows available.');
  }

  return rows;
};

const parseCsvLine = (line) => {
  const values = [];
  let current = '';
  let inQuotes = false;

  for (let index = 0; index < line.length; index += 1) {
    const character = line[index];
    if (character === '"') {
      if (inQuotes && line[index + 1] === '"') {
        current += '"';
        index += 1;
      } else {
        inQuotes = !inQuotes;
      }
      continue;
    }

    if (character === ',' && !inQuotes) {
      values.push(current);
      current = '';
      continue;
    }

    current += character;
  }

  values.push(current);
  return values;
};

const normalizeHistoryDateKey = (value) => {
  const raw = String(value || '').trim();
  if (!raw) {
    return '';
  }

  if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) {
    return raw;
  }

  const match = raw.match(/^(\d{2})-([A-Za-z]{3})-(\d{4})$/);
  if (!match) {
    return raw;
  }

  const [, day, monthLabel, year] = match;
  const monthIndex = MONTHS.findIndex((label) => label.toLowerCase() === monthLabel.toLowerCase());
  if (monthIndex < 0) {
    return raw;
  }

  return `${year}-${String(monthIndex + 1).padStart(2, '0')}-${day}`;
};

const normalizeContributors = (payload) => {
  const rows = payload.data || [];
  const advance = payload.advance || {};
  const niftyRow = rows.find((item) => item.symbol === 'NIFTY 50');

  const transformed = rows
    .filter((row) => row.symbol !== 'NIFTY 50')
    .map((row) => ({
      symbol: row.symbol || '',
      last: parseNumber(row.lastPrice),
      pChange: parseNumber(row.pChange),
      previousClose: parseNumber(row.previousClose),
      open: parseNumber(row.open),
      dayHigh: parseNumber(row.dayHigh),
      dayLow: parseNumber(row.dayLow),
      yearHigh: parseNumber(row.yearHigh),
      yearLow: parseNumber(row.yearLow),
      perChange365d: parseNumber(row.perChange365d),
      perChange30d: parseNumber(row.perChange30d),
    }))
    .sort((left, right) => Math.abs(right.pChange) - Math.abs(left.pChange));

  return {
    timestamp: payload.timestamp || '',
    lastPrice: parseNumber(niftyRow?.lastPrice),
    indexChange: parseNumber(niftyRow?.pChange),
    advances: Number(advance.advances || 0),
    declines: Number(advance.declines || 0),
    rows: transformed,
  };
};

const normalizeFiiDii = (payload) => {
  const rows = Array.isArray(payload) ? payload : payload.data || [];
  const fii = rows.find((item) => item.category === 'FII/FPI') || {};
  const dii = rows.find((item) => item.category === 'DII') || {};
  return {
    date: fii.date || dii.date || '',
    fiiNet: parseNumber(fii.netValue),
    diiNet: parseNumber(dii.netValue),
  };
};

const extractOpenInterest = (payload) => {
  const records = payload.records || {};
  const data = records.data || [];
  const spot = parseNumber(records.underlyingValue);
  const atm = Math.round(spot / 50) * 50;
  const strikes = Array.from({ length: 13 }, (_, index) => atm - 300 + index * 50);
  const expiry = formatExpiryLabel(getFirstExpiry(data));
  const normalizedStrikes = strikes.map((strikePrice) => {
    const ce = (data.find((item) => item.CE?.strikePrice === strikePrice) || {}).CE || {};
    const pe = (data.find((item) => item.PE?.strikePrice === strikePrice) || {}).PE || {};
    return {
      strikePrice,
      callOI: parseNumber(ce.openInterest),
      callOIChange: parseNumber(ce.changeinOpenInterest),
      // Net resting quantity at the TOUCH. totalBuyQuantity/totalSellQuantity
      // aggregate the whole book including orders that will never fill; on the
      // 11-Nov-2026 snapshot they ran ~200x these and disagreed in sign at
      // 25300 CE (book 6:1 sell, touch 2:1 buy).
      callBidAsk: parseNumber(ce.buyQuantity1) - parseNumber(ce.sellQuantity1),
      callBookNet: parseNumber(ce.totalBuyQuantity) - parseNumber(ce.totalSellQuantity),
      callLtp: parseNumber(ce.lastPrice),
      callIV: parseNumber(ce.impliedVolatility),
      putOI: parseNumber(pe.openInterest),
      putOIChange: parseNumber(pe.changeinOpenInterest),
      putBidAsk: parseNumber(pe.buyQuantity1) - parseNumber(pe.sellQuantity1),
      putBookNet: parseNumber(pe.totalBuyQuantity) - parseNumber(pe.totalSellQuantity),
      putLtp: parseNumber(pe.lastPrice),
      putIV: parseNumber(pe.impliedVolatility),
    };
  });

  const positioning = buildPositioningChanges(normalizedStrikes);

  const totalCallOI = normalizedStrikes.reduce((s, r) => s + r.callOI, 0);
  const totalPutOI = normalizedStrikes.reduce((s, r) => s + r.putOI, 0);
  const pcr = totalCallOI > 0 ? totalPutOI / totalCallOI : 0;

  return {
    timestamp: records.timestamp || '',
    spot,
    expiry,
    strikes: normalizedStrikes,
    positioning,
    pcr,
    rawRecords: data,
  };
};

const buildPositioningChanges = (strikes) => {
  /* Resting interest is accumulated in RUPEES (quantity x premium) rather than
     in contracts, so the two sides are commensurable: lots of a cheap option no
     longer count the same as lots of an expensive one. Sub-rupee legs are
     skipped because one tick there is a 20%+ price change.
     Mirrors scripts/lib/option-flow.mjs, which is the tested implementation and
     the one the archive uses -- keep the two in step. */
  const MIN_PREMIUM = 1;
  const totals = strikes.reduce((accumulator, strikeRow) => {
    const netOIChange = strikeRow.putOIChange - strikeRow.callOIChange;
    const ivSkew = strikeRow.putIV - strikeRow.callIV;
    const callRupees = strikeRow.callLtp >= MIN_PREMIUM ? strikeRow.callBidAsk * strikeRow.callLtp : 0;
    const putRupees = strikeRow.putLtp >= MIN_PREMIUM ? strikeRow.putBidAsk * strikeRow.putLtp : 0;

    return {
      netPositioningChange: accumulator.netPositioningChange + netOIChange,
      restingCallRupees: accumulator.restingCallRupees + callRupees,
      restingPutRupees: accumulator.restingPutRupees + putRupees,
      ivSkewTotal: accumulator.ivSkewTotal + ivSkew,
    };
  }, {
    netPositioningChange: 0,
    restingCallRupees: 0,
    restingPutRupees: 0,
    ivSkewTotal: 0,
  });

  const strongestShift = strikes.reduce((best, current) => {
    const currentNetChange = current.putOIChange - current.callOIChange;
    if (!best) {
      return {
        strikePrice: current.strikePrice,
        netChange: currentNetChange,
      };
    }

    return Math.abs(currentNetChange) > Math.abs(best.netChange)
      ? {
        strikePrice: current.strikePrice,
        netChange: currentNetChange,
      }
      : best;
  }, null);

  const averageIvSkew = strikes.length ? totals.ivSkewTotal / strikes.length : 0;
  /* The old 'Bullish/Bearish positioning build' label required the OI term and
     the order-book term to agree in sign, but they encode OPPOSITE economics:
     put OI building is read as writing (bullish), while net resting BUY interest
     in puts is people trying to buy puts (bearish). On 11-Nov-2026 both were
     positive and the page asserted bullish from two components that disagreed
     about what was happening. Which sign is right is not identifiable from a
     chain snapshot -- it needs the archive in data/option-flow. Until then this
     reports figures and no direction. */
  const strongestShiftLabel = strongestShift
    ? `${strongestShift.strikePrice} (${signed(strongestShift.netChange)})`
    : '-';
  const restingNetRupees = totals.restingPutRupees - totals.restingCallRupees;
  const note = strongestShift
    ? `Largest open-interest shift at ${strongestShift.strikePrice} (${signed(strongestShift.netChange)}); `
      + `chain net ${signed(totals.netPositioningChange)}. `
      + `Resting interest at the touch: calls ${restingLabel(totals.restingCallRupees)}, `
      + `puts ${restingLabel(totals.restingPutRupees)}. IV skew ${signed(averageIvSkew)}%. `
      + 'Descriptive only; no direction is implied.'
    : 'Positioning changes are waiting for the next option-chain refresh.';

  return {
    netPositioningChange: totals.netPositioningChange,
    restingCallRupees: totals.restingCallRupees,
    restingPutRupees: totals.restingPutRupees,
    restingNetRupees,
    ivSkew: averageIvSkew,
    strongestShiftLabel,
    note,
  };
};

const signalDirection = (value) => (value > 0 ? 1 : value < 0 ? -1 : 0);

/* Names what was compared. "Aligned sentiment" read the same on a broad rally
   and a broad selloff, and also when an input was simply missing. */
const summariseSignals = ({
  divergences, priceDirection, positioningDirection, breadthDirection, institutionalDirection,
}) => {
  if (divergences.length) {
    return `Signals conflict: ${divergences.join('; ')}`;
  }
  if (!priceDirection) {
    return 'Signals: Nifty flat, nothing to compare';
  }
  const agreeing = [
    ['breadth', breadthDirection],
    ['options', positioningDirection],
    ['FII/DII', institutionalDirection],
  ].filter(([, direction]) => direction === priceDirection).map(([name]) => name);
  if (!agreeing.length) {
    return 'Signals: not enough data to compare';
  }
  const names = ['price', ...agreeing];
  const list = `${names.slice(0, -1).join(', ')} and ${names[names.length - 1]}`;
  return `Signals agree: ${list} ${names.length === 2 ? 'both' : 'all'} point ${priceDirection > 0 ? 'up' : 'down'}`;
};

const buildOpenInterestSignals = ({ openInterest, contributors, fiiDii, indexSummary }) => {
  const priceDirection = signalDirection(indexSummary.percentChange);
  const positioningDirection = signalDirection(openInterest.positioning.netPositioningChange);
  const breadthDirection = signalDirection(contributors.advances - contributors.declines);
  const institutionalDirection = signalDirection((fiiDii.fiiNet || 0) + (fiiDii.diiNet || 0));
  const divergences = [];

  if (priceDirection > 0 && positioningDirection < 0) divergences.push('Price up vs defensive options');
  if (priceDirection < 0 && positioningDirection > 0) divergences.push('Price down vs supportive options');
  if (priceDirection > 0 && breadthDirection < 0) divergences.push('Price up vs weak breadth');
  if (priceDirection < 0 && breadthDirection > 0) divergences.push('Price down vs resilient breadth');
  if (priceDirection > 0 && institutionalDirection < 0) divergences.push('Price up vs net negative institutions');
  if (priceDirection < 0 && institutionalDirection > 0) divergences.push('Price down vs supportive institutions');

  /* Replaces the old "Upside trap"/"Downside trap" scorer, which ranked on
     `callOIChange + |callBidAsk|` -- open-interest contracts ADDED to
     pending-order quantity. On the 11-Nov-2026 snapshot the OI term was 7.3% of
     the winning score (25400: OI 68,802 against book -871,130), so the ranking
     was effectively pure resting quantity with an OI rounding error on top. Its
     condition also fired on 4 of the 6 strikes within 150 points of spot, which
     made "No clear trap" the rare state rather than the signal.

     Now: rank on rupees at the touch, and report the OI shift beside it instead
     of inside it. Still descriptive -- a strike carrying resting sell interest
     is not evidence the market will fail there. */
  const MIN_PREMIUM = 1;
  const nearSpotRows = (openInterest.strikes || []).filter((row) => Math.abs(row.strikePrice - openInterest.spot) <= 150);
  const pressureCandidates = nearSpotRows.flatMap((row) => ([
    { side: 'CE', strike: row.strikePrice, netQty: row.callBidAsk, ltp: row.callLtp, oiChange: row.callOIChange },
    { side: 'PE', strike: row.strikePrice, netQty: row.putBidAsk, ltp: row.putLtp, oiChange: row.putOIChange },
  ])).filter((c) => c.netQty < 0 && c.ltp >= MIN_PREMIUM).map((c) => ({
    label: `${c.strike} ${c.side} resting sell ${compactNumber.format(Math.abs(c.netQty) * c.ltp)}`,
    rupees: Math.abs(c.netQty) * c.ltp,
    oiChangeRupees: c.oiChange * c.ltp,
    tone: '',
  }));

  const topTrap = pressureCandidates.reduce((best, current) => {
    if (!best) return current;
    return current.rupees > best.rupees ? current : best;
  }, null);

  const divergenceSummary = summariseSignals({
    divergences, priceDirection, positioningDirection, breadthDirection, institutionalDirection,
  });
  const pressureLabel = topTrap?.label || 'None near spot';
  const pressureTone = topTrap?.tone || '';
  const noteParts = [];

  noteParts.push(divergenceSummary);
  if (topTrap) {
    noteParts.push(`Largest resting sell interest at the touch: ${topTrap.label}`);
  }

  return {
    divergenceScore: divergences.length,
    divergenceSummary,
    pressureLabel,
    pressureTone,
    note: noteParts.join('. ') + '.',
  };
};

const buildBlackScholes = (openInterestPayload) => {
  const rawRecords = openInterestPayload.rawRecords || [];
  const expiryDate = parseDisplayExpiry(openInterestPayload.expiry);
  const today = new Date();
  today.setHours(0, 0, 0, 0);
  const daysToExpiry = Math.max(Math.round((expiryDate.getTime() - today.getTime()) / 86400000), 1);
  const years = daysToExpiry / 365;
  const rate = 0.1;

  return {
    timestamp: openInterestPayload.timestamp,
    spot: openInterestPayload.spot,
    expiry: openInterestPayload.expiry,
    rows: openInterestPayload.strikes.map((strikeRow) => {
      const ce = (rawRecords.find((item) => item.CE?.strikePrice === strikeRow.strikePrice) || {}).CE || {};
      const pe = (rawRecords.find((item) => item.PE?.strikePrice === strikeRow.strikePrice) || {}).PE || {};
      const callIv = parseNumber(ce.impliedVolatility) / 100 || 0.2;
      const putIv = parseNumber(pe.impliedVolatility) / 100 || 0.2;
      return {
        strikePrice: strikeRow.strikePrice,
        call: {
          marketPrice: parseNumber(ce.lastPrice),
          bsValue: blackScholes(openInterestPayload.spot, strikeRow.strikePrice, years, rate, callIv, 'call'),
          iv: parseNumber(ce.impliedVolatility),
        },
        put: {
          marketPrice: parseNumber(pe.lastPrice),
          bsValue: blackScholes(openInterestPayload.spot, strikeRow.strikePrice, years, rate, putIv, 'put'),
          iv: parseNumber(pe.impliedVolatility),
        },
      };
    }),
  };
};

const buildLowIv = (payload) => {
  const records = payload.records || {};
  const data = records.data || [];
  const spot = parseNumber(records.underlyingValue);
  const expiries = [...new Set(data.map((item) => formatExpiryLabel(item.CE?.expiryDate || item.PE?.expiryDate)).filter(Boolean))].slice(0, 4);
  const rowsByExpiry = {};

  expiries.forEach((expiry) => {
    const rows = [];
    data.forEach((item) => {
      const contractExpiry = formatExpiryLabel(item.CE?.expiryDate || item.PE?.expiryDate);
      const strike = item.CE?.strikePrice || item.PE?.strikePrice;
      if (contractExpiry !== expiry || !strike || Math.abs(strike - spot) > 1000) {
        return;
      }

      [['CE', item.CE], ['PE', item.PE]].forEach(([type, contract]) => {
        if (!contract) {
          return;
        }

        const iv = parseNumber(contract.impliedVolatility);
        const volume = parseNumber(contract.totalTradedVolume);
        if (iv <= 0 || volume <= 0) {
          return;
        }

        rows.push({
          type,
          strike,
          expiry,
          iv,
          oiChangePercent: parseNumber(contract.pchangeinOpenInterest),
          lastPrice: parseNumber(contract.lastPrice),
          oi: parseNumber(contract.openInterest),
        });
      });
    });

    rows.sort((left, right) => left.iv - right.iv);
    rowsByExpiry[expiry] = rows.slice(0, 10);
  });

  return {
    timestamp: records.timestamp || '',
    expiries,
    defaultExpiry: expiries[0] || '',
    rowsByExpiry,
  };
};

const renderHolidayCalendar = (holidayPayload) => {
  setText('holidayMeta', 'Exchange holidays are marked in red. Saturdays and Sundays are treated as market holidays.');
  document.getElementById('holidayCalendarGrid').innerHTML = holidayPayload.months.map((month) => `
    <article class="holiday-month">
      <h3>${month.label}</h3>
      <div class="holiday-weekdays">${WEEKDAYS.map((day) => `<span>${day}</span>`).join('')}</div>
      <div class="holiday-days">${month.cells.map((cell) => {
        if (!cell) {
          return '<div class="holiday-day empty"></div>';
        }
        const classes = ['holiday-day'];
        if (cell.isWeekend) classes.push('weekend');
        if (cell.isHoliday) classes.push('holiday');
        return `<div class="${classes.join(' ')}" title="${escapeHtml(cell.descriptions.join(' | '))}"><span>${cell.day}</span>${cell.isHoliday ? '<small>Closed</small>' : ''}</div>`;
      }).join('')}</div>
      ${month.holidays.length ? `<ul class="holiday-list">${month.holidays.map((holiday) => `
        <li class="holiday-item">
          <span class="holiday-item-date">${holiday.tradingDate} • ${holiday.weekDay}</span>
          <span class="holiday-item-text">${escapeHtml(holiday.description)}</span>
        </li>
      `).join('')}</ul>` : '<p class="holiday-month-note">Weekends are highlighted as non-trading days.</p>'}
    </article>
  `).join('');
};

const renderMetricGrid = (id, metrics) => {
  document.getElementById(id).innerHTML = metrics.map((metric) => `
    <article class="metric">
      <div class="metric-label">${metric.label}</div>
      <div class="metric-value ${metric.tone || ''}">${metric.value}</div>
    </article>
  `).join('');
};

const renderChipList = (id, items) => {
  document.getElementById(id).innerHTML = items.map((item) => `<li>${item}</li>`).join('');
};

const getMarketTapeCategory = (item) => String(item?.source || '').split('/').pop()?.trim() || 'International';

const buildMarketTapeHighlights = (items) => {
  const filteredItems = items.filter((item) => !/\bvix\b/i.test(String(item.label || '')));
  const orderedCategories = ['Indices', 'Futures', 'Commodities', 'Currencies'];
  const parts = orderedCategories.map((category) => {
    const categoryItems = filteredItems.filter((item) => getMarketTapeCategory(item) === category);
    if (!categoryItems.length) {
      return null;
    }

    const topMover = categoryItems.reduce((best, current) => {
      if (!best) return current;
      return Math.abs(current.changePercent) > Math.abs(best.changePercent) ? current : best;
    }, null);

    if (!topMover) {
      return null;
    }

    const shortLabel = String(topMover.label || '').replace(/\s*\((Open|Close)\)\s*$/i, '').trim();
    return `${category} - ${shortLabel} ${signed(topMover.changePercent)}%`;
  }).filter(Boolean);

  return parts.length ? `Top Movements: ${parts.join(' , ')}` : 'Top Movements: Waiting for world markets.';
};

const renderMarketTape = (items) => {
  const host = document.getElementById('marketTape');
  if (!items.length) {
    setText('marketTapeHighlights', 'Top Movements: Waiting for world markets.');
    host.innerHTML = '<p>No market tape available.</p>';
    lastMarketTapeMarkup = '';
    return;
  }

  // ADRs are Indian companies priced in the US overnight, not world markets, so
  // they run in their own row instead of scrolling among indices and currencies.
  const isAdr = (item) => /\bADR\b/.test(String(item.source || ''));
  const adrItems = items.filter(isAdr);
  const worldItems = items.filter((item) => !isAdr(item));

  const chipsFor = (rowItems) => rowItems.map((item) => `
    <article class="ticker-chip ${tone(item.changePercent)}" tabindex="0">
      <span class="ticker-label">${item.label}</span>
      <span class="ticker-value">${formatTickerValue(item.last)}</span>
      <span class="ticker-change ${tone(item.changePercent)}">${signed(item.changePercent)}%</span>
      ${Number.isFinite(item.extendedChangePercent) && item.extendedChangePercent !== 0
        ? `<span class="ticker-ext">ext ${signed(item.extendedChangePercent)}%</span>`
        : ''}
    </article>
  `).join('');

  const rowFor = (rowItems, label, modifier) => {
    const chips = chipsFor(rowItems);
    return `
      <div class="ticker-row${modifier ? ` ${modifier}` : ''}">
        ${label ? `<span class="ticker-row-label">${label}</span>` : ''}
        <div class="ticker-marquee">
          <div class="ticker-track">${chips}${chips}</div>
        </div>
      </div>
    `;
  };

  setText('marketTapeMeta', 'Global market pulse for the current session. Hover to pause the tape and read each move.');
  setText('marketTapeHighlights', buildMarketTapeHighlights(items));

  const markup = rowFor(worldItems.length ? worldItems : items)
    + (adrItems.length ? rowFor(adrItems, 'Indian ADRs \u00b7 US overnight', 'ticker-row-adr') : '');

  // The rail re-renders every 60s but the world row takes 110s to scroll once,
  // so rebuilding unconditionally restarted the animation mid-cycle and read as
  // a stutter just past the seam. Skip identical redraws, and carry the scroll
  // position across the ones that really do change.
  if (markup === lastMarketTapeMarkup && host.querySelector('.ticker-track')) {
    return;
  }

  const carried = [...host.querySelectorAll('.ticker-track')]
    .map((track) => (track.getAnimations ? (track.getAnimations()[0] || {}).currentTime : null));

  host.innerHTML = markup;
  lastMarketTapeMarkup = markup;

  [...host.querySelectorAll('.ticker-track')].forEach((track, index) => {
    const animation = track.getAnimations ? track.getAnimations()[0] : null;
    if (animation && carried[index] != null) {
      animation.currentTime = carried[index];
    }
  });
};

const renderNewsFeed = (newsFeed) => {
  const items = newsFeed.items || [];
  const list = document.getElementById('newsFeedList');
  if (!items.length) {
    list.innerHTML = '<li class="news-feed-item">No headlines available.</li>';
    return;
  }

  list.innerHTML = items.map((item) => `
    <li class="news-feed-item">
      <a href="${item.link}" target="_blank" rel="noreferrer">
        <span class="news-source">${item.source}</span>
        <span class="news-title">${item.title}</span>
        <span class="news-time">${escapeHtml(item.publishedAtLabel || formatDateTime(item.publishedAt))}</span>
      </a>
    </li>
  `).join('');
};

const renderBarChart = (id, rows, mapper, legendId, title, expanded = false, options = {}) => {
  if (!rows.length) {
    document.getElementById(id).innerHTML = '<p>No data available.</p>';
    return;
  }

  const mapped = rows.map(mapper);
  const maxValue = Math.max(...mapped.flatMap((item) => [Math.abs(item.valueA), Math.abs(item.valueB), 1]));
  const width = expanded ? 1400 : 960;
  const height = expanded ? 520 : 360;
  const top = 28;
  const bottom = 48;
  const chartHeight = height - top - bottom;
  const baseline = top + chartHeight / 2;
  const left = 60;
  const groupWidth = (width - left - 20) / mapped.length;
  const barWidth = Math.max(expanded ? 12 : 8, groupWidth / 3);
  const axisFormatter = options.axisFormatter || formatAxisValueCompact;
  const tooltipFormatter = options.tooltipFormatter || formatSignedValueLabel;

  const bars = mapped.map((item, index) => {
    const x = left + index * groupWidth + groupWidth * 0.15;
    return [
      buildSvgRect(x, baseline, barWidth, item.valueA, maxValue, item.colorA, chartHeight / 2, `${item.label} - ${item.labelA}: ${tooltipFormatter(item.valueA)}`),
      buildSvgRect(x + barWidth + 6, baseline, barWidth, item.valueB, maxValue, item.colorB, chartHeight / 2, `${item.label} - ${item.labelB}: ${tooltipFormatter(item.valueB)}`),
      `<text x="${x + barWidth}" y="${height - 12}" text-anchor="middle" font-size="${expanded ? 15 : 11}" fill="#4d6971">${item.label}</text>`,
    ].join('');
  }).join('');

  if (legendId) {
    document.getElementById(legendId).innerHTML = renderLegend(mapped[0]);
  }

  chartState[id] = {
    title,
    legendHtml: renderLegend(mapped[0]),
    render: (targetId, expandedMode) => renderBarChart(targetId, rows, mapper, null, title, expandedMode, options),
  };

  document.getElementById(id).innerHTML = `
    <svg viewBox="0 0 ${width} ${height}" preserveAspectRatio="none" role="img" aria-label="${title}">
      ${renderSignedAxisGrid({ left, width, top, height, bottom, baseline, maxValue, expanded, formatter: axisFormatter })}
      ${bars}
    </svg>
  `;
};

const renderSingleSeriesChart = (id, rows, mapper, legendId, title, expanded = false, options = {}) => {
  if (!rows.length) {
    document.getElementById(id).innerHTML = '<p>No data available.</p>';
    return;
  }

  const mapped = rows.map(mapper);
  const maxValue = Math.max(...mapped.map((item) => Math.abs(item.value) || 0), 1);
  const width = expanded ? 1400 : 960;
  const height = expanded ? 520 : 360;
  const top = 24;
  const baseline = height - 48;
  const left = 60;
  const chartHeight = baseline - top;
  const groupWidth = (width - left - 20) / mapped.length;
  const barWidth = Math.max(expanded ? 8 : 6, Math.min(expanded ? 18 : 12, groupWidth * 0.34));
  const axisFormatter = options.axisFormatter || formatAxisValueCompact;
  const tooltipFormatter = options.tooltipFormatter || formatCroresValueLabel;

  const bars = mapped.map((item, index) => {
    const scaledHeight = (Math.abs(item.value) / maxValue) * chartHeight;
    const x = left + index * groupWidth + (groupWidth - barWidth) / 2;
    const y = baseline - scaledHeight;
    return [
      `<rect x="${x}" y="${y}" width="${barWidth}" height="${scaledHeight}" rx="6" fill="${item.color}" opacity="0.9"><title>${item.label}: ${tooltipFormatter(item.value)}</title></rect>`,
      `<text x="${x + barWidth / 2}" y="${height - 12}" text-anchor="middle" font-size="${expanded ? 15 : 11}" font-weight="700" fill="#26444d">${item.label}</text>`,
    ].join('');
  }).join('');

  const legendHtml = `<div class="legend-item"><span class="legend-swatch" style="background:${mapped[0].color}"></span>${mapped[0].labelA}</div>`;
  if (legendId) {
    document.getElementById(legendId).innerHTML = legendHtml;
  }

  chartState[id] = {
    title,
    legendHtml,
    render: (targetId, expandedMode) => renderSingleSeriesChart(targetId, rows, mapper, null, title, expandedMode, options),
  };

  document.getElementById(id).innerHTML = `
    <svg viewBox="0 0 ${width} ${height}" preserveAspectRatio="none" role="img" aria-label="${title}">
      ${renderPositiveAxisGrid({ left, width, top, baseline, maxValue, expanded, formatter: axisFormatter })}
      ${bars}
    </svg>
  `;
};

const renderGroupedSeriesChart = (id, rows, mapper, legendId, title, expanded = false, options = {}) => {
  if (!rows.length) {
    document.getElementById(id).innerHTML = '<p>No data available.</p>';
    return;
  }

  const mapped = rows.map(mapper);
  const seriesCount = Math.max(...mapped.map((item) => item.series.length), 1);
  const maxValue = Math.max(
    ...mapped.flatMap((item) => item.series.map((series) => Math.abs(series.value || 0))),
    1,
  );
  const hasNegative = mapped.some((item) => item.series.some((series) => (series.value || 0) < 0));
  const minBaseline = (!hasNegative && options.minBaseline != null) ? options.minBaseline : 0;
  const effectiveRange = maxValue - minBaseline;
  const width = expanded ? 1440 : 980;
  const height = expanded ? 520 : 360;
  const top = 28;
  const bottom = 56;
  const left = 72;
  const chartHeight = height - top - bottom;
  const baseline = hasNegative ? top + chartHeight / 2 : height - bottom;
  const groupWidth = (width - left - 24) / mapped.length;
  const gap = expanded ? 4 : 3;
  const barWidth = Math.max(
    expanded ? 5 : 4,
    Math.min(expanded ? 14 : 9, (groupWidth - gap * (seriesCount - 1)) / Math.max(seriesCount, 1)),
  );
  const usedWidth = seriesCount * barWidth + (seriesCount - 1) * gap;
  const axisFormatter = options.axisFormatter || formatAxisValueCompact;
  const tooltipFormatter = options.tooltipFormatter || formatCroresValueLabel;

  const bars = mapped.map((item, index) => {
    const startX = left + index * groupWidth + Math.max((groupWidth - usedWidth) / 2, 0);
    const seriesRects = item.series.map((series, seriesIndex) => {
      if (!series.value) {
        return '';
      }

      let scaledHeight;
      if (hasNegative) {
        scaledHeight = (Math.abs(series.value) / maxValue) * (chartHeight / 2);
      } else {
        scaledHeight = (Math.max(series.value - minBaseline, 0) / Math.max(effectiveRange, 1)) * chartHeight;
      }
      if (scaledHeight > 0 && scaledHeight < 3) {
        scaledHeight = 3;
      }

      const x = startX + seriesIndex * (barWidth + gap);
      const y = series.value >= 0 ? baseline - scaledHeight : baseline;
      const tooltipText = series.tooltip || `${item.label} - ${series.label}: ${tooltipFormatter(series.value)}`;
      return `<rect x="${x}" y="${y}" width="${barWidth}" height="${scaledHeight}" rx="4" fill="${series.color}" opacity="0.92"><title>${tooltipText}</title></rect>`;
    }).join('');

    return `${seriesRects}<text x="${left + index * groupWidth + groupWidth / 2}" y="${height - 16}" text-anchor="middle" font-size="${expanded ? 15 : 11}" font-weight="700" fill="#26444d">${item.label}</text>`;
  }).join('');

  const legendHtml = mapped[0].series
    .map((series) => `<div class="legend-item"><span class="legend-swatch" style="background:${series.color}"></span>${series.label}</div>`)
    .join('');

  if (legendId) {
    document.getElementById(legendId).innerHTML = legendHtml;
  }

  chartState[id] = {
    title,
    legendHtml,
    render: (targetId, expandedMode) => renderGroupedSeriesChart(targetId, rows, mapper, null, title, expandedMode, options),
  };

  document.getElementById(id).innerHTML = `
    <svg viewBox="0 0 ${width} ${height}" preserveAspectRatio="none" role="img" aria-label="${title}">
      ${hasNegative
        ? renderSignedAxisGrid({ left, width, top, height, bottom, baseline, maxValue, expanded, formatter: axisFormatter })
        : renderPositiveAxisGrid({ left, width, top, baseline, maxValue, expanded, formatter: axisFormatter, minBaseline })}
      ${bars}
    </svg>
  `;
};

const renderStackedSeriesChart = (id, rows, mapper, legendId, title, expanded = false) => {
  if (!rows.length) {
    document.getElementById(id).innerHTML = '<p>No data available.</p>';
    return;
  }

  const mapped = rows.map(mapper);
  const maxValue = Math.max(
    ...mapped.map((item) => item.segments.reduce((sum, segment) => sum + Math.abs(segment.value || 0), 0)),
    1,
  );
  const width = expanded ? 1400 : 960;
  const height = expanded ? 520 : 360;
  const top = 24;
  const baseline = height - 48;
  const left = 60;
  const groupWidth = (width - left - 20) / mapped.length;
  const barWidth = Math.max(expanded ? 30 : 22, groupWidth * 0.58);
  const chartHeight = baseline - top;

  const bars = mapped.map((item, index) => {
    const total = item.segments.reduce((sum, segment) => sum + Math.abs(segment.value || 0), 0);
    const x = left + index * groupWidth + (groupWidth - barWidth) / 2;
    let currentY = baseline;

    const segments = item.segments.map((segment) => {
      if (!segment.value) {
        return '';
      }

      let scaledHeight = (Math.abs(segment.value) / maxValue) * chartHeight;
      if (scaledHeight > 0 && scaledHeight < 3) {
        scaledHeight = 3;
      }

      currentY -= scaledHeight;
      return `<rect x="${x}" y="${currentY}" width="${barWidth}" height="${scaledHeight}" rx="6" fill="${segment.color}" opacity="0.92"></rect>`;
    }).join('');

    return [
      segments,
      `<text x="${x + barWidth / 2}" y="${height - 12}" text-anchor="middle" font-size="${expanded ? 15 : 11}" fill="#4d6971">${item.label}</text>`,
      `<text x="${x + barWidth / 2}" y="${Math.max(currentY - 8, top + 12)}" text-anchor="middle" font-size="${expanded ? 13 : 10}" fill="#14313b">${formatCompact(total)}</text>`,
    ].join('');
  }).join('');

  const legendHtml = OPTION_CHAIN_MARKET_ACTIVITY_SERIES
    .map((series) => `<div class="legend-item"><span class="legend-swatch" style="background:${series.color}"></span>${series.label}</div>`)
    .join('');

  if (legendId) {
    document.getElementById(legendId).innerHTML = legendHtml;
  }

  chartState[id] = {
    title,
    legendHtml,
    render: (targetId, expandedMode) => renderStackedSeriesChart(targetId, rows, mapper, null, title, expandedMode),
  };

  document.getElementById(id).innerHTML = `
    <svg viewBox="0 0 ${width} ${height}" preserveAspectRatio="none" role="img" aria-label="${title}">
      <line x1="${left}" x2="${width - 10}" y1="${baseline}" y2="${baseline}" stroke="rgba(15,76,92,0.18)" stroke-width="1.2"></line>
      <text x="18" y="24" font-size="${expanded ? 14 : 11}" fill="#4d6971">${formatCompact(maxValue)}</text>
      <text x="18" y="${baseline - 6}" font-size="${expanded ? 14 : 11}" fill="#4d6971">0</text>
      ${bars}
    </svg>
  `;
};

const buildSvgRect = (x, baseline, width, value, maxValue, color, maxHeight, tooltip) => {
  const scaledHeight = (Math.abs(value) / maxValue) * maxHeight;
  const y = value >= 0 ? baseline - scaledHeight : baseline;
  return `<rect x="${x}" y="${y}" width="${width}" height="${scaledHeight}" rx="5" fill="${color}" opacity="0.88"><title>${escapeHtml(tooltip)}</title></rect>`;
};

const renderPositiveAxisGrid = ({ left, width, top, baseline, maxValue, expanded, formatter, minBaseline = 0 }) => {
  const range = maxValue - minBaseline;
  const ticks = range > 0
    ? [maxValue, minBaseline + range * 0.75, minBaseline + range * 0.5, minBaseline + range * 0.25, minBaseline]
    : [maxValue, maxValue * 0.75, maxValue * 0.5, maxValue * 0.25, 0];
  return ticks.map((tick) => {
    const y = range > 0
      ? baseline - (((tick - minBaseline) / range) * (baseline - top))
      : baseline - ((tick / maxValue) * (baseline - top));
    return `
      <line x1="${left}" x2="${width - 10}" y1="${y}" y2="${y}" stroke="rgba(15,76,92,0.1)" stroke-width="1"></line>
      <text x="18" y="${y + 4}" font-size="${expanded ? 14 : 11}" font-weight="700" fill="#26444d">${formatter(tick)}</text>
    `;
  }).join('');
};

const renderSignedAxisGrid = ({ left, width, top, height, bottom, baseline, maxValue, expanded, formatter }) => {
  const upperHeight = baseline - top;
  const lowerHeight = height - bottom - baseline;
  const ticks = [maxValue, maxValue / 2, 0, -maxValue / 2, -maxValue];
  return ticks.map((tick) => {
    let y = baseline;
    if (tick > 0) {
      y = baseline - ((tick / maxValue) * upperHeight);
    } else if (tick < 0) {
      y = baseline + ((Math.abs(tick) / maxValue) * lowerHeight);
    }

    return `
      <line x1="${left}" x2="${width - 10}" y1="${y}" y2="${y}" stroke="rgba(15,76,92,0.1)" stroke-width="1"></line>
      <text x="18" y="${y + 4}" font-size="${expanded ? 14 : 11}" font-weight="700" fill="#26444d">${formatter(tick)}</text>
    `;
  }).join('');
};

const renderLegend = (sample) => `
  <div class="legend-item"><span class="legend-swatch" style="background:${sample.colorA}"></span>${sample.labelA}</div>
  <div class="legend-item"><span class="legend-swatch" style="background:${sample.colorB}"></span>${sample.labelB}</div>
`;

const bindChartExpansion = () => {
  document.querySelectorAll('.chart-panel').forEach((panel) => {
    panel.onclick = (event) => {
      if (event.target.closest('button')) {
        return;
      }
      openChartModal(panel.dataset.chartTarget, panel.dataset.chartTitle);
    };
  });
  document.querySelectorAll('.chart-expand').forEach((button) => {
    button.onclick = () => openChartModal(button.dataset.chartTarget, button.dataset.chartTitle);
  });
  document.getElementById('chartModalClose').onclick = closeChartModal;
  document.querySelectorAll('[data-close-modal="true"]').forEach((element) => {
    element.onclick = closeChartModal;
  });
};

const openChartModal = (chartId, title) => {
  const modal = document.getElementById('chartModal');
  const modalLegend = document.getElementById('chartModalLegend');
  const state = chartState[chartId];
  if (!state) {
    return;
  }
  document.getElementById('chartModalTitle').textContent = title;
  modal.hidden = false;
  document.body.classList.add('modal-open');
  modalLegend.innerHTML = state.legendHtml || '';
  state.render('chartModalBody', true);
};

const closeChartModal = () => {
  document.getElementById('chartModal').hidden = true;
  document.body.classList.remove('modal-open');
};

const renderLowIv = (lowIv, selectedExpiry) => {
  const select = document.getElementById('lowIvExpirySelect');
  const expiries = lowIv.expiries || [];
  select.innerHTML = expiries.map((expiry) => `<option value="${expiry}">${expiry}</option>`).join('');
  if (!expiries.length) {
    document.getElementById('lowIvRows').innerHTML = '<tr><td colspan="6">No low IV data available.</td></tr>';
    renderMetricGrid('lowIvSummary', [
      { label: 'Tracked Expiries', value: '0' },
      { label: 'Selected Expiry', value: '-' },
      { label: 'Lowest IV', value: '-' },
      { label: 'Cheapest Contract', value: '-' },
    ]);
    return;
  }
  select.value = selectedExpiry;
  select.onchange = () => updateLowIvRows(lowIv, select.value);
  updateLowIvRows(lowIv, selectedExpiry);
};

const updateLowIvRows = (lowIv, expiry) => {
  const rows = lowIv.rowsByExpiry?.[expiry] || [];
  document.getElementById('lowIvRows').innerHTML = rows.map((row) => `
    <tr>
      <td>${row.type}</td>
      <td>${row.strike}</td>
      <td>${row.expiry}</td>
      <td>${formatNumber(row.iv)}%</td>
      <td class="${tone(row.oiChangePercent)}">${signed(row.oiChangePercent)}%</td>
      <td>${formatNumber(row.lastPrice)}</td>
    </tr>
  `).join('');
  renderMetricGrid('lowIvSummary', [
    { label: 'Tracked Expiries', value: String(lowIv.expiries.length) },
    { label: 'Selected Expiry', value: expiry || '-' },
    { label: 'Lowest IV', value: rows[0] ? `${rows[0].iv.toFixed(2)}%` : '-' },
    { label: 'Cheapest Contract', value: lowestLabel(rows) },
  ]);
};

const parseNumber = (value) => {
  if (value === null || value === undefined || value === '') return 0;
  if (typeof value === 'number') return value;
  const cleaned = String(value).replace(/,/g, '').replace(/%/g, '').trim();
  return cleaned ? Number(cleaned) || 0 : 0;
};

const formatExpiryLabel = (value) => {
  if (!value) return '';
  if (value.includes('-') && value.split('-')[1]?.length === 3) {
    return value;
  }
  const parts = value.split('-');
  if (parts.length !== 3) return value;
  const [day, month, year] = parts;
  return `${day}-${MONTHS[Number(month) - 1] || month}-${year}`;
};

const parseDisplayExpiry = (value) => {
  const parts = (value || '').split('-');
  if (parts.length !== 3) {
    return new Date(Date.now() + 86400000);
  }
  const monthIndex = MONTHS.indexOf(parts[1]);
  return new Date(Number(parts[2]), monthIndex >= 0 ? monthIndex : 0, Number(parts[0]));
};

const getFirstExpiry = (rows) => {
  const sample = rows.find((item) => item.CE?.expiryDate || item.PE?.expiryDate) || {};
  return sample.CE?.expiryDate || sample.PE?.expiryDate || '';
};

const getLowestIvLabel = (lowIv) => {
  const rows = lowIv.rowsByExpiry?.[lowIv.defaultExpiry] || [];
  return rows[0] ? `${rows[0].type} ${rows[0].strike} @ ${rows[0].iv.toFixed(2)}%` : '-';
};

const blackScholes = (spot, strike, years, rate, sigma, optionType) => {
  const normalizedSigma = sigma > 0 ? sigma : 0.2;
  const normalizedYears = years > 0 ? years : 1 / 365;
  const d1 = (Math.log(spot / strike) + (rate + 0.5 * normalizedSigma * normalizedSigma) * normalizedYears) / (normalizedSigma * Math.sqrt(normalizedYears));
  const d2 = d1 - normalizedSigma * Math.sqrt(normalizedYears);
  if (optionType === 'call') {
    return spot * normCdf(d1) - strike * Math.exp(-rate * normalizedYears) * normCdf(d2);
  }
  return strike * Math.exp(-rate * normalizedYears) * normCdf(-d2) - spot * normCdf(-d1);
};

const normCdf = (value) => 0.5 * (1 + erf(value / Math.sqrt(2)));

const erf = (value) => {
  const sign = value >= 0 ? 1 : -1;
  const absolute = Math.abs(value);
  const a1 = 0.254829592;
  const a2 = -0.284496736;
  const a3 = 1.421413741;
  const a4 = -1.453152027;
  const a5 = 1.061405429;
  const p = 0.3275911;
  const t = 1 / (1 + p * absolute);
  const y = 1 - (((((a5 * t + a4) * t) + a3) * t + a2) * t + a1) * t * Math.exp(-absolute * absolute);
  return sign * y;
};

const formatDateTime = (isoString) => {
  if (!isoString) return '-';
  const date = parseFeedDate(isoString);
  return !date ? isoString : new Intl.DateTimeFormat('en-IN', {
    timeZone: IST_TIMEZONE,
    day: '2-digit',
    month: 'short',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: true,
  }).format(date).replace(',', '') + ' IST';
};

const formatNumber = (value) => {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return '-';
  return currency.format(Number(value));
};

const formatCompact = (value) => {
  const abs = Math.abs(Number(value));
  if (abs >= 10000000) return `${(value / 1000000).toFixed(1)}M`;
  if (abs >= 100000) return `${(value / 100000).toFixed(1)}L`;
  if (abs >= 1000) return `${(value / 1000).toFixed(1)}K`;
  return Number(value).toFixed(0);
};

const formatAxisValueCompact = (value) => {
  const number = Number(value);
  if (Number.isNaN(number) || number === 0) return '0';
  const abs = Math.abs(number);
  if (abs >= 100000) return `${(number / 100000).toFixed(1)}L`;
  if (abs >= 1000) return `${(number / 1000).toFixed(1)}K`;
  return number.toFixed(0);
};

const formatCroresAxisCompact = (value) => `${formatAxisValueCompact(value)} Cr`;

const formatCroresValueLabel = (value) => `${currency.format(Number(value || 0))} Cr`;

const formatSignedValueLabel = (value) => signed(value);

const formatLargeCompact = (value) => {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return '-';
  return compactNumber.format(Number(value));
};

const formatArchiveDateLabel = (value) => {
  if (!value) return '-';
  const [day, month] = String(value).split('-');
  return `${day} ${month || ''}`.trim();
};

const formatTickerValue = (value) => {
  if (value === null || value === undefined) return '-';
  if (typeof value === 'string') return value;
  if (Number.isNaN(Number(value))) return '-';
  const number = Number(value);
  return Math.abs(number) >= 1000 ? currency.format(number) : number.toFixed(2);
};

/* Resting interest is signed: positive is net buy at the touch, negative net
   sell. A tile reading "-3.9L" is unreadable, so say which side it is. */
const restingLabel = (value) => {
  const number = Number(value);
  if (!Number.isFinite(number) || number === 0) return '-';
  return `${compactNumber.format(Math.abs(number))} ${number > 0 ? 'buy' : 'sell'}`;
};

const signed = (value) => {
  const number = Number(value);
  if (Number.isNaN(number)) return '-';
  return `${number > 0 ? '+' : ''}${number.toFixed(2)}`;
};

const tone = (value) => {
  const number = Number(value);
  if (Number.isNaN(number) || number === 0) return '';
  return number > 0 ? 'positive' : 'negative';
};

const rowColors = (pctChange) => {
  const number = Number(pctChange) || 0;
  const absChange = Math.min(Math.abs(number), 10) / 10;
  const intensity = Math.sqrt(absChange);
  if (number > 0) {
    return `background: rgba(200,255,${Math.floor(200 - 50 * (1 - intensity))},0.38);`;
  }
  if (number < 0) {
    return `background: rgba(255,${Math.floor(200 - 40 * intensity)},${Math.floor(200 - 40 * intensity)},0.38);`;
  }
  return '';
};

const averageGap = (rows, side) => {
  if (!rows.length) return 0;
  return rows.reduce((sum, row) => sum + (row[side].marketPrice - row[side].bsValue), 0) / rows.length;
};

const peakLabel = (rows, key) => {
  if (!rows.length) return '-';
  const best = [...rows].sort((left, right) => Math.abs(right[key]) - Math.abs(left[key]))[0];
  return `${best.strikePrice} (${signed(best[key])})`;
};

const lowestLabel = (rows) => {
  if (!rows.length) return '-';
  const best = [...rows].sort((left, right) => left.lastPrice - right.lastPrice)[0];
  return `${best.type} ${best.strike}`;
};

const parseEmbeddedJson = (text) => {
  const start = text.indexOf('{');
  const end = text.lastIndexOf('}');
  if (start === -1 || end === -1 || end <= start) {
    throw new Error('Holiday payload could not be parsed.');
  }
  return JSON.parse(text.slice(start, end + 1));
};

const normalizeHolidayPayload = (records) => {
  const deduped = [];
  const seen = new Set();
  records.forEach((record) => {
    const key = `${record.tradingDate}-${record.description}`;
    if (!seen.has(key)) {
      seen.add(key);
      deduped.push(record);
    }
  });

  const year = deduped.length ? Number(deduped[0].tradingDate.split('-')[2]) : new Date().getFullYear();
  const holidayMap = new Map();
  deduped.forEach((record) => {
    const date = parseTradingDate(record.tradingDate);
    const key = toDateKey(date);
    if (!holidayMap.has(key)) {
      holidayMap.set(key, []);
    }
    holidayMap.get(key).push(record.description);
  });

  return {
    updatedAt: new Date().toISOString(),
    year,
    months: MONTHS.map((label, monthIndex) => buildHolidayMonth(label, monthIndex, year, deduped, holidayMap)),
  };
};

const buildHolidayMonth = (label, monthIndex, year, records, holidayMap) => {
  const firstDay = new Date(year, monthIndex, 1);
  const lastDay = new Date(year, monthIndex + 1, 0);
  const monthRecords = records.filter((record) => parseTradingDate(record.tradingDate).getMonth() === monthIndex);
  const cells = [];

  for (let filler = 0; filler < firstDay.getDay(); filler += 1) {
    cells.push(null);
  }

  for (let day = 1; day <= lastDay.getDate(); day += 1) {
    const date = new Date(year, monthIndex, day);
    const key = toDateKey(date);
    const isWeekend = date.getDay() === 0 || date.getDay() === 6;
    const descriptions = holidayMap.get(key) || (isWeekend ? ['Weekend'] : []);
    cells.push({
      day,
      isWeekend,
      isHoliday: descriptions.length > 0,
      descriptions,
    });
  }

  return {
    label,
    cells,
    holidays: monthRecords,
  };
};

const parseTradingDate = (value) => {
  const [day, month, year] = String(value || '').split('-');
  return new Date(Number(year), MONTHS.indexOf(month), Number(day));
};

const toDateKey = (date) => `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}-${String(date.getDate()).padStart(2, '0')}`;

const escapeHtml = (value) => String(value)
  .replace(/&/g, '&amp;')
  .replace(/</g, '&lt;')
  .replace(/>/g, '&gt;')
  .replace(/"/g, '&quot;');

const normalizeHeadlineKey = (value) => cleanHeadlineTitle(value || '', '')
  .toLowerCase()
  .replace(/&amp;/g, 'and')
  .replace(/\b(business standard|livemint|bloomberg economics|bloomberg)\b/g, '')
  .replace(/\s*[|:-]\s*(live|latest|update|updates)\b.*$/g, '')
  .replace(/[^a-z0-9]+/g, ' ')
  .trim();

const parseStooqQuoteLine = (rawText, label) => {
  const quoteLine = String(rawText || '')
    .split(/\r?\n/)
    .map((line) => line.trim())
    .find((line) => /^[^,]+,\d{4}-\d{2}-\d{2},/.test(line));

  if (!quoteLine) {
    throw new Error(`No quote line returned for ${label}.`);
  }

  const parts = quoteLine.split(',');
  if (parts.length < 7 || parts[1] === 'N/D') {
    throw new Error(`Incomplete quote returned for ${label}.`);
  }

  const openPrice = parseNumber(parts[3]);
  const closePrice = parseNumber(parts[6]);
  const changePercent = openPrice ? ((closePrice - openPrice) / openPrice) * 100 : 0;

  return {
    label,
    last: closePrice,
    changePercent,
    source: 'Stooq',
    updatedAt: `${parts[1]} ${parts[2]}`,
  };
};

const formatMarkdownInline = (value) => escapeHtml(value)
  .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>')
  .replace(/__(.+?)__/g, '<strong>$1</strong>')
  .replace(/\*(.+?)\*/g, '<em>$1</em>')
  .replace(/_(.+?)_/g, '<em>$1</em>')
  .replace(/`(.+?)`/g, '<code>$1</code>');

const renderMarkdown = (value) => {
  const lines = String(value || '').replace(/\r\n/g, '\n').split('\n');
  const blocks = [];
  let paragraph = [];
  let listType = null;
  let listItems = [];
  let tableRows = [];

  const flushParagraph = () => {
    if (!paragraph.length) {
      return;
    }
    blocks.push(`<p>${formatMarkdownInline(paragraph.join(' '))}</p>`);
    paragraph = [];
  };

  const flushList = () => {
    if (!listItems.length || !listType) {
      return;
    }
    blocks.push(`<${listType}>${listItems.map((item) => `<li>${formatMarkdownInline(item)}</li>`).join('')}</${listType}>`);
    listItems = [];
    listType = null;
  };

  const splitRow = (row) => row.replace(/^\||\|$/g, '').split('|').map((cell) => cell.trim());

  const flushTable = () => {
    if (!tableRows.length) {
      return;
    }
    // A GFM table needs a header plus an alignment row (| :--- | ---: |).
    const isSeparator = tableRows.length > 1
      && /^\|?[\s:|-]+\|?$/.test(tableRows[1]) && tableRows[1].includes('-');
    if (!isSeparator) {
      tableRows.forEach((row) => blocks.push(`<p>${formatMarkdownInline(row)}</p>`));
      tableRows = [];
      return;
    }

    const aligns = splitRow(tableRows[1]).map((cell) => {
      if (/^:-+:$/.test(cell)) return ' style="text-align:center"';
      if (/^-+:$/.test(cell)) return ' style="text-align:right"';
      return '';
    });
    const cellsFor = (row, tag) => splitRow(row)
      .map((cell, i) => `<${tag}${aligns[i] || ''}>${formatMarkdownInline(cell)}</${tag}>`)
      .join('');

    const head = `<thead><tr>${cellsFor(tableRows[0], 'th')}</tr></thead>`;
    const body = tableRows.slice(2)
      .map((row) => `<tr>${cellsFor(row, 'td')}</tr>`).join('');
    blocks.push(`<div class="md-table-wrap"><table class="md-table">${head}<tbody>${body}</tbody></table></div>`);
    tableRows = [];
  };

  lines.forEach((line) => {
    const trimmed = line.trim();
    if (!trimmed) {
      flushParagraph();
      flushList();
      flushTable();
      return;
    }

    if (trimmed.startsWith('|')) {
      flushParagraph();
      flushList();
      tableRows.push(trimmed);
      return;
    }
    flushTable();

    const headingMatch = trimmed.match(/^(#{1,4})\s+(.+)$/);
    if (headingMatch) {
      flushParagraph();
      flushList();
      const level = Math.min(4, headingMatch[1].length + 1);
      blocks.push(`<h${level}>${formatMarkdownInline(headingMatch[2])}</h${level}>`);
      return;
    }

    const bulletMatch = trimmed.match(/^[-*]\s+(.+)$/);
    if (bulletMatch) {
      flushParagraph();
      if (listType && listType !== 'ul') {
        flushList();
      }
      listType = 'ul';
      listItems.push(bulletMatch[1]);
      return;
    }

    const orderedMatch = trimmed.match(/^\d+[.)]\s+(.+)$/);
    if (orderedMatch) {
      flushParagraph();
      if (listType && listType !== 'ol') {
        flushList();
      }
      listType = 'ol';
      listItems.push(orderedMatch[1]);
      return;
    }

    flushList();
    paragraph.push(trimmed);
  });

  flushParagraph();
  flushList();
  flushTable();

  return blocks.join('') || `<p>${formatMarkdownInline(String(value || ''))}</p>`;
};

const getNextAiRefreshDelay = () => {
  const now = new Date();
  for (let offset = 0; offset < 8; offset += 1) {
    const candidateDate = new Date(now);
    candidateDate.setHours(0, 0, 0, 0);
    candidateDate.setDate(candidateDate.getDate() + offset);
    if (candidateDate.getDay() === 0 || candidateDate.getDay() === 6) {
      continue;
    }

    for (const hour of AI_REFRESH_HOURS) {
      const candidate = new Date(candidateDate);
      candidate.setHours(hour, 0, 0, 0);
      if (candidate > now) {
        return candidate.getTime() - now.getTime();
      }
    }
  }
  return 3 * 60 * 60 * 1000;
};

const scheduleAiRefresh = () => {
  if (aiRefreshTimer) {
    window.clearTimeout(aiRefreshTimer);
    aiRefreshTimer = null;
  }

  aiRefreshTimer = window.setTimeout(() => {
    loadAiData().catch((error) => {
      console.error('Scheduled AI load failed', error);
    }).finally(() => {
      scheduleAiRefresh();
    });
  }, getNextAiRefreshDelay());
};

const bindDonateModal = () => {
  const modal = document.getElementById('donateModal');
  const openButton = document.getElementById('donateButton');
  const closeButton = document.getElementById('donateClose');

  if (!modal || !openButton || !closeButton) {
    return;
  }

  modal.hidden = true;
  modal.setAttribute('aria-hidden', 'true');

  const closeModal = () => {
    modal.hidden = true;
    modal.setAttribute('aria-hidden', 'true');
    document.body.classList.remove('modal-open');
  };

  openButton.onclick = () => {
    modal.hidden = false;
    modal.setAttribute('aria-hidden', 'false');
    document.body.classList.add('modal-open');
  };
  closeButton.onclick = closeModal;
  modal.onclick = (event) => {
    if (event.target === modal) {
      closeModal();
    }
  };
  window.addEventListener('keydown', (event) => {
    if (event.key === 'Escape' && !modal.hidden) {
      closeModal();
    }
  });
};

const bindNewsletterForm = () => {
  const form = document.getElementById('newsletterForm');
  const emailInput = document.getElementById('newsletterEmail');
  const submitButton = document.getElementById('newsletterSubmit');
  const status = document.getElementById('newsletterStatus');
  const toggleButton = document.getElementById('newsletterToggle');
  const tray = document.getElementById('newsletterTray');

  if (!form || !emailInput || !submitButton || !status) {
    return;
  }

  const setTrayState = (open) => {
    if (!tray || !toggleButton) {
      return;
    }
    tray.hidden = !open;
    toggleButton.setAttribute('aria-expanded', open ? 'true' : 'false');
    if (open) {
      emailInput.focus();
    }
  };

  if (toggleButton && tray) {
    toggleButton.onclick = () => setTrayState(tray.hidden);
  }

  const setStatus = (message, tone = '') => {
    status.textContent = message;
    status.className = `subscribe-status${tone ? ` ${tone}` : ''}`;
  };

  if (!NEWSLETTER_SUBSCRIBE_URL) {
    setStatus('Email signup is waiting for the Supabase subscription endpoint to be configured.', 'is-error');
    submitButton.disabled = true;
    return;
  }

  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    const email = String(emailInput.value || '').trim();
    if (!email) {
      setStatus('Enter an email address to subscribe.', 'is-error');
      return;
    }

    submitButton.disabled = true;
    setStatus('Submitting your request...');

    try {
      const response = await fetch(NEWSLETTER_SUBSCRIBE_URL, {
        method: 'POST',
        headers: {
          'Content-Type': 'text/plain;charset=UTF-8',
        },
        body: JSON.stringify({
          email,
          publishableKey: SUPABASE_PUBLISHABLE_KEY || undefined,
        }),
      });

      const payload = await response.json().catch(() => ({}));
      if (!response.ok) {
        throw new Error(payload?.error || `Subscription failed: ${response.status}`);
      }

      emailInput.value = '';
      setStatus(payload?.message || 'Subscription saved. You will receive the 8 PM AI Brief newsletter on trading days.', 'is-success');
      setTrayState(false);
    } catch (error) {
      const message = error?.message === 'Failed to fetch'
        ? 'Subscription request could not reach the newsletter endpoint. Check the Edge Function deployment and CORS settings.'
        : (error?.message || 'Subscription failed. Please try again later.');
      setStatus(message, 'is-error');
    } finally {
      submitButton.disabled = false;
    }
  });
};

const syncRefreshToggle = () => {
  const toggle = document.getElementById('autoRefreshToggle');
  if (!toggle) {
    return;
  }
  toggle.checked = true;
  toggle.onchange = () => {
    if (toggle.checked) {
      startRealtimeRefresh();
      loadRealtimeData().catch((error) => {
        console.error('Realtime load failed', error);
      });
      return;
    }
    stopRealtimeRefresh();
  };
};

const startRealtimeRefresh = () => {
  stopRealtimeRefresh();
  realtimeRefreshTimer = window.setInterval(() => {
    loadRealtimeData({ preferLive: (Date.now() - lastMarketTapeLoadAt) >= MARKET_TAPE_REFRESH_MS }).catch((error) => {
      console.error('Scheduled realtime load failed', error);
    });
  }, REALTIME_REFRESH_MS);
};

const stopRealtimeRefresh = () => {
  if (realtimeRefreshTimer) {
    window.clearInterval(realtimeRefreshTimer);
    realtimeRefreshTimer = null;
  }
};

loadAiData().catch((error) => {
  console.error('AI load failed', error);
  renderAiError(error?.message || 'AI analysis refresh failed.');
});

loadRealtimeData().catch((error) => {
  console.error('Realtime load failed', error);
  const message = error?.message || 'Realtime refresh failed.';
  renderHeadlineError(message);
  renderMarketTapeError(message);
  renderLiveError(message);
  renderHolidayError(message);
});

syncRefreshToggle();
bindDonateModal();
bindNewsletterForm();

scheduleAiRefresh();
startRealtimeRefresh();
