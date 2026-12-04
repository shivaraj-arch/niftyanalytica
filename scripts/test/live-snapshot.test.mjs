/** node --test scripts/test/ */
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

/* assets/app.js is a classic script, not a module, so these pure helpers are
   lifted out by brace matching and evaluated on their own. The alternative is
   a DOM, which none of this logic needs.

   What is pinned here is the pair of rules that let the page show 3-Dec's
   close during 4-Dec's session: the snapshot source was chosen by which fetch
   answered rather than by which copy was current, and nothing anywhere
   compared a snapshot's age against the session it was being shown in. */

const APP_PATH = path.resolve(fileURLToPath(new URL('.', import.meta.url)), '../../assets/app.js');

function extractDecl(src, name) {
  const re = new RegExp(`^const ${name} = `, 'm');
  const m = re.exec(src);
  assert.ok(m, `declaration not found in app.js: ${name}`);
  let depth = 0;
  let quote = null;
  let lineComment = false;
  let blockComment = false;
  let i = m.index + m[0].length;
  for (; i < src.length; i += 1) {
    const c = src[i];
    const n = src[i + 1];
    if (lineComment) { if (c === '\n') lineComment = false; continue; }
    if (blockComment) { if (c === '*' && n === '/') { blockComment = false; i += 1; } continue; }
    if (quote) { if (c === '\\') { i += 1; continue; } if (c === quote) quote = null; continue; }
    if (c === '/' && n === '/') { lineComment = true; i += 1; continue; }
    if (c === '/' && n === '*') { blockComment = true; i += 1; continue; }
    if (c === '"' || c === "'" || c === '`') { quote = c; continue; }
    if (c === '(' || c === '[' || c === '{') { depth += 1; continue; }
    if (c === ')' || c === ']' || c === '}') { depth -= 1; continue; }
    if (c === ';' && depth === 0) break;
  }
  return src.slice(m.index, i + 1);
}

const NAMES = [
  'IST_TIMEZONE',
  'STALE_SNAPSHOT_OPEN_MAX_AGE_MS',
  'STALE_SNAPSHOT_CLOSED_MAX_AGE_MS',
  'MARKET_OPEN_MINUTE_IST',
  'PRE_MARKET_END_MINUTE_IST',
  'MARKET_CLOSE_MINUTE_IST',
  'POST_MARKET_START_MINUTE_IST',
  'LAST_LIVE_FETCH_MINUTE_IST',
  'getIstClock',
  'getIstDateKey',
  'getNseHoliday',
  'getMarketSessionState',
  'parseFeedDate',
  'parseTimestampValue',
  'getSnapshotTimestamp',
  'getSnapshotAgeMs',
  'pickFresherSnapshot',
  'getSnapshotStaleness',
  'formatAgeLabel',
  'hasContributorRows',
];
const EXPORTS = [
  'getSnapshotStaleness',
  'getSnapshotAgeMs',
  'pickFresherSnapshot',
  'hasContributorRows',
  'formatAgeLabel',
];

const appSrc = fs.readFileSync(APP_PATH, 'utf8');
const helperSrc = [
  'const NSE_HOLIDAYS_BY_DATE = new Map();',
  ...NAMES.map((name) => extractDecl(appSrc, name)),
  `export { ${EXPORTS.join(', ')} };`,
].join('\n');
const helpers = await import(`data:text/javascript;base64,${Buffer.from(helperSrc).toString('base64')}`);

const {
  getSnapshotStaleness, getSnapshotAgeMs, pickFresherSnapshot, hasContributorRows, formatAgeLabel,
} = helpers;

const withRows = (fetchedAt, rows = 2) => ({
  fetchedAt,
  contributors: { data: Array.from({ length: rows }, (_, i) => ({ symbol: `S${i}` })) },
});

// 4-Dec-2026 12:57 IST, mid-session; and 20:30 IST the same day.
const MID_SESSION = new Date('2026-12-04T07:27:00Z');
const EVENING = new Date('2026-12-04T15:00:00Z');

test('a snapshot with no constituent rows is not treated as having them', () => {
  assert.equal(hasContributorRows(withRows('2026-12-04T09:31:00Z')), true);
  assert.equal(hasContributorRows({ fetchedAt: 'x', contributors: {} }), false);
  // One row is the index summary alone -- the contributors table would be empty.
  assert.equal(hasContributorRows(withRows('2026-12-04T09:31:00Z', 1)), false);
  assert.equal(hasContributorRows(null), false);
});

test('between two usable copies the fresher one wins', () => {
  const stale = withRows('2026-12-03T10:30:02.766Z');
  const fresh = withRows('2026-12-04T09:31:00Z');
  assert.equal(pickFresherSnapshot(stale, fresh), fresh);
  assert.equal(pickFresherSnapshot(fresh, stale), fresh);
  assert.equal(pickFresherSnapshot(null, stale), stale);
  assert.equal(pickFresherSnapshot(stale, null), stale);
});

test('an open session calls anything over 20 minutes stale', () => {
  const at = (minutesAgo) => ({ fetchedAt: new Date(MID_SESSION.getTime() - minutesAgo * 60000).toISOString() });
  assert.equal(getSnapshotStaleness(at(5), MID_SESSION).isStale, false);
  assert.equal(getSnapshotStaleness(at(19), MID_SESSION).isStale, false);
  assert.equal(getSnapshotStaleness(at(25), MID_SESSION).isStale, true);
  assert.equal(getSnapshotStaleness(at(5), MID_SESSION).limitMs, 20 * 60 * 1000);
});

test('the previous session\'s close is stale once a new session is on', () => {
  // The exact snapshot the site served on 4-Dec: NSE's 3-Dec 16:00 IST print.
  const frozen = { fetchedAt: '2026-12-03T10:30:02.766Z' };
  const verdict = getSnapshotStaleness(frozen, MID_SESSION);
  assert.equal(verdict.isStale, true);
  assert.equal(formatAgeLabel(verdict.ageMs), '20h 56m old');
});

test('once the session is over the last print may stand', () => {
  assert.equal(getSnapshotStaleness({ fetchedAt: '2026-12-04T10:00:00Z' }, EVENING).isStale, false);
  assert.equal(getSnapshotStaleness({ fetchedAt: '2026-12-04T10:00:00Z' }, EVENING).limitMs, 18 * 60 * 60 * 1000);
  // But not for days on end.
  assert.equal(getSnapshotStaleness({ fetchedAt: '2026-12-02T10:00:00Z' }, EVENING).isStale, true);
});

test('an undated snapshot is stale rather than brand new', () => {
  assert.equal(getSnapshotStaleness({ fetchedAt: '' }, MID_SESSION).isStale, true);
  assert.equal(getSnapshotAgeMs({ fetchedAt: '' }), Number.POSITIVE_INFINITY);
  assert.equal(formatAgeLabel(Number.POSITIVE_INFINITY), 'unknown age');
});

test('age and session verdict are read off the same instant', () => {
  // Age once came from Date.now() while the session came from the argument, so
  // a snapshot five minutes before the given instant read as hours old.
  const at = { fetchedAt: new Date(MID_SESSION.getTime() - 5 * 60000).toISOString() };
  assert.equal(getSnapshotAgeMs(at, MID_SESSION.getTime()), 5 * 60000);
  assert.equal(getSnapshotStaleness(at, MID_SESSION).ageMs, 5 * 60000);
});

test('age wording', () => {
  assert.equal(formatAgeLabel(25 * 60000), '25 min old');
  assert.equal(formatAgeLabel((21 * 60 + 5) * 60000), '21h 5m old');
  assert.equal(formatAgeLabel(50 * 3600000), '2d 2h old');
});
