/* Helpers for the nightly market-activity archive sync.
   Kept out of scripts/update-market-activity-history.mjs so the retry and
   ordering rules can be tested without reaching nsearchives. */

/* NSE answers 404 for an archive it has not published yet and 403 when its edge
   refuses the caller. The two need opposite handling -- wait for the first,
   retry the second -- so the caller tags absence with this error. */
export class ArchiveAbsentError extends Error {
  constructor(message) {
    super(message);
    this.name = "ArchiveAbsentError";
  }
}

/* Exit code the sync uses to tell the workflow "NSE has not published this
   session's archive yet", so a run that fired early skips quietly instead of
   reporting a failure. 78 is EX_CONFIG from sysexits.h, far from the 1 that
   every other failure returns. */
export const ARCHIVE_ABSENT_EXIT_CODE = 78;

/* nsearchives refuses a GitHub runner now and then -- 403 at the edge for a
   file that exists and that a browser fetches fine. The waits are long because
   the block outlives a quick retry: four attempts spread over ~3.5 minutes,
   which a nightly job can afford and which has outlasted every refusal seen so
   far. */
export const ARCHIVE_RETRY_DELAYS_MS = [5000, 20000, 60000, 120000];

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/* Runs fetchOnce until it resolves or the delays run out. An absent archive is
   final: no amount of waiting conjures a file NSE has not written. */
export async function fetchWithRetries(fetchOnce, options = {}) {
  const delays = options.delays ?? ARCHIVE_RETRY_DELAYS_MS;
  const wait = options.sleep ?? sleep;
  const log = options.log ?? ((message) => console.warn(message));

  let attempt = 0;
  for (;;) {
    try {
      return await fetchOnce(attempt);
    } catch (error) {
      if (error instanceof ArchiveAbsentError) {
        throw error;
      }
      const delay = delays[attempt];
      if (delay === undefined) {
        throw error;
      }
      const reason = error instanceof Error ? error.message : String(error);
      log(`${reason}; retrying in ${Math.round(delay / 1000)}s `
        + `(attempt ${attempt + 2} of ${delays.length + 1}).`);
      await wait(delay);
      attempt += 1;
    }
  }
}

const MONTHS = {
  jan: 0, feb: 1, mar: 2, apr: 3, may: 4, jun: 5,
  jul: 6, aug: 7, sep: 8, oct: 9, nov: 10, dec: 11,
};

/* "15-Dec-2026" -> a sortable number, or null for anything else. */
export function archiveDateKey(value) {
  const match = /^(\d{1,2})-([A-Za-z]{3})-(\d{4})$/.exec(String(value ?? "").trim());
  if (!match) {
    return null;
  }
  const month = MONTHS[match[2].toLowerCase()];
  if (month === undefined) {
    return null;
  }
  return Date.UTC(Number(match[3]), month, Number(match[1]));
}

/* app.js reads this CSV in file order: rows[rows.length - 1] is "today" on the
   hero market cap and slice(-22) is "the last 22 sessions". A row appended out
   of order -- which is what backfilling a session NSE refused earlier would do
   -- would therefore date the chart wrongly, so every write re-sorts. Rows
   whose date will not parse keep their order, at the end, rather than being
   dropped or silently re-dated. */
export function sortRowsByArchiveDate(rows, dateOf) {
  return rows
    .map((row, index) => ({ row, index, key: archiveDateKey(dateOf(row)) }))
    .sort((a, b) => {
      if (a.key === null || b.key === null) {
        if (a.key !== b.key) {
          return a.key === null ? 1 : -1;
        }
        return a.index - b.index;
      }
      return a.key === b.key ? a.index - b.index : a.key - b.key;
    })
    .map((entry) => entry.row);
}
