/** node --test scripts/test/ */
import test from 'node:test';
import assert from 'node:assert/strict';
import { ALLOWED_SOURCES, isAllowedSource } from '../lib/news-feed.mjs';

/* The rail is Google News RSS search, and Google names the publisher in each
   item's <source> tag. It also indexes Facebook Pages as publishers, so on
   2026-12-15 an anonymous futures tip sheet ran in the rail bylined "Facebook"
   and "Facebook" was advertised in sourcesAvailable. These pin the allowlist
   that now stands between the feed and the page. */

test('the approved publisher list is what ships', () => {
  assert.deepEqual(ALLOWED_SOURCES, [
    'DD News',
    'Rediff MoneyWiz',
    'Livemint',
    'Upstox',
    'Business Standard',
    'Investing.com India',
    'News18',
    'Bloomberg',
  ]);
});

test('every approved publisher is accepted', () => {
  for (const source of ALLOWED_SOURCES) {
    assert.equal(isAllowedSource(source), true, `${source} should be allowed`);
  }
});

test('the social sources that started this are rejected', () => {
  for (const source of ['Facebook', 'facebook', 'X (formerly Twitter)', 'Reddit', 'YouTube', 'Telegram']) {
    assert.equal(isAllowedSource(source), false, `${source} should be rejected`);
  }
});

test('a publisher sub-desk rides in on its parent', () => {
  // Google labels the same publisher's desks separately between refreshes.
  assert.equal(isAllowedSource('Bloomberg Economics'), true);
  assert.equal(isAllowedSource('Bloomberg Technology'), true);
  assert.equal(isAllowedSource('Business Standard Hindi'), true);
});

test('a lookalike publisher cannot ride in on a bare prefix', () => {
  // The match is on a word boundary, not startsWith.
  assert.equal(isAllowedSource('Bloomberger Daily'), false);
  assert.equal(isAllowedSource('News18x'), false);
  assert.equal(isAllowedSource('Upstoxx'), false);
  assert.equal(isAllowedSource('Livemintage'), false);
});

test('casing and stray whitespace do not decide the outcome', () => {
  assert.equal(isAllowedSource('  business standard  '), true);
  assert.equal(isAllowedSource('BUSINESS   STANDARD'), true);
  assert.equal(isAllowedSource('rediff  moneywiz'), true);
});

test('an unnamed source is rejected rather than defaulted in', () => {
  // parseRssItems falls back to "Google News" when <source> is absent, which is
  // an aggregator label, not a publisher — it must not reach the rail.
  assert.equal(isAllowedSource('Google News'), false);
  assert.equal(isAllowedSource(''), false);
  assert.equal(isAllowedSource(null), false);
  assert.equal(isAllowedSource(undefined), false);
});

test('a publisher that shows up under its domain still counts', () => {
  // Google alternates between "Bloomberg" and "Bloomberg.com" on the same
  // outlet; the word-boundary match alone dropped the latter.
  assert.equal(isAllowedSource('Bloomberg.com'), true);
  assert.equal(isAllowedSource('bloomberg.com'), true);
  // The alias resolves one exact label, so a neighbour of it stays out.
  assert.equal(isAllowedSource('Bloomberg.com.ru'), false);
});
