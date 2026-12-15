/** node --test scripts/test/ */
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {
  ARCHIVE_ABSENT_EXIT_CODE, ARCHIVE_RETRY_DELAYS_MS, ArchiveAbsentError,
  archiveDateKey, fetchWithRetries, sortRowsByArchiveDate,
} from '../lib/market-activity.mjs';

/* Collects the waits instead of serving them, so a test for the four-attempt
   ladder finishes in milliseconds rather than three and a half minutes. */
function recorder() {
  const waits = [];
  return { waits, sleep: async (ms) => { waits.push(ms); } };
}

test('a refused archive is retried until it answers', async () => {
  const { waits, sleep } = recorder();
  let calls = 0;
  const body = await fetchWithRetries(() => {
    calls += 1;
    if (calls < 3) {
      throw new Error('Request failed: 403 https://nsearchives.nseindia.com/x.csv');
    }
    return Promise.resolve('csv');
  }, { delays: [1, 2, 3], sleep, log: () => {} });

  assert.equal(body, 'csv');
  assert.equal(calls, 3);
  assert.deepEqual(waits, [1, 2]);
});

test('the last refusal is what surfaces once the waits run out', async () => {
  const { waits, sleep } = recorder();
  let calls = 0;
  await assert.rejects(
    fetchWithRetries(() => {
      calls += 1;
      return Promise.reject(new Error(`403 on attempt ${calls}`));
    }, { delays: [1, 2, 3], sleep, log: () => {} }),
    /403 on attempt 4/,
  );
  assert.equal(calls, 4, 'four delays-plus-one attempts');
  assert.deepEqual(waits, [1, 2, 3]);
});

test('an archive NSE has not written yet is not retried', async () => {
  const { waits, sleep } = recorder();
  let calls = 0;
  await assert.rejects(
    fetchWithRetries(() => {
      calls += 1;
      return Promise.reject(new ArchiveAbsentError('Request failed: 404 .../MA161226.csv'));
    }, { delays: [1, 2, 3], sleep, log: () => {} }),
    ArchiveAbsentError,
  );
  assert.equal(calls, 1, 'waiting does not conjure a file NSE has not published');
  assert.deepEqual(waits, []);
});

test('the default ladder outlasts a block of several minutes', () => {
  const total = ARCHIVE_RETRY_DELAYS_MS.reduce((sum, ms) => sum + ms, 0);
  assert.ok(total >= 120000, `ladder spans only ${total}ms`);
  assert.ok(ARCHIVE_RETRY_DELAYS_MS.every((ms) => ms > 0));
});

test('the workflow branches on the same absent-archive exit code', () => {
  const workflow = fs.readFileSync(
    path.resolve(import.meta.dirname, '../../.github/workflows/sync-close-snapshot.yml'),
    'utf8',
  );
  assert.match(workflow, new RegExp(`-eq ${ARCHIVE_ABSENT_EXIT_CODE}\\b`),
    'the shell test and ARCHIVE_ABSENT_EXIT_CODE must agree, or a quiet skip becomes a red run');
});

test('archive dates parse, and anything else reports as unparseable', () => {
  assert.equal(archiveDateKey('15-Dec-2026'), Date.UTC(2026, 11, 15));
  assert.ok(archiveDateKey('09-Dec-2026') < archiveDateKey('10-Dec-2026'));
  assert.ok(archiveDateKey('31-Dec-2025') < archiveDateKey('01-Jan-2026'));
  for (const junk of ['', null, undefined, 'date', '2026-12-15', '15-Xyz-2026', '15-Dec-26']) {
    assert.equal(archiveDateKey(junk), null, `parsed ${JSON.stringify(junk)}`);
  }
});

test('a backfilled session lands in date order, not at the end', () => {
  const rows = ['11-Dec-2026,a', '14-Dec-2026,b', '15-Dec-2026,c', '10-Dec-2026,backfill'];
  const sorted = sortRowsByArchiveDate(rows, (row) => row.split(',')[0]);
  assert.deepEqual(sorted, ['10-Dec-2026,backfill', '11-Dec-2026,a', '14-Dec-2026,b', '15-Dec-2026,c']);
});

test('an already ordered file is left byte-identical', () => {
  const rows = ['10-Dec-2026,a', '11-Dec-2026,b', '14-Dec-2026,c'];
  assert.deepEqual(sortRowsByArchiveDate(rows, (row) => row.split(',')[0]), rows);
});

test('rows with the same date keep the order they were written in', () => {
  const rows = ['14-Dec-2026,first', '14-Dec-2026,second', '14-Dec-2026,third'];
  assert.deepEqual(sortRowsByArchiveDate(rows, (row) => row.split(',')[0]), rows);
});

test('an unreadable date is kept at the end, never dropped or re-dated', () => {
  const rows = ['15-Dec-2026,c', 'junk,x', '14-Dec-2026,b', 'more junk,y'];
  const sorted = sortRowsByArchiveDate(rows, (row) => row.split(',')[0]);
  assert.deepEqual(sorted, ['14-Dec-2026,b', '15-Dec-2026,c', 'junk,x', 'more junk,y']);
  assert.equal(sorted.length, rows.length);
});
