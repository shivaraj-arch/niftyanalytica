/** node --test scripts/test/*.test.mjs */
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';

const source = fs.readFileSync(new URL('../../assets/app.js', import.meta.url), 'utf8');
const start = source.indexOf('const summariseSignals = ');
const code = source.slice(start, source.indexOf('\n};\n', start) + 3);
const summariseSignals = new Function(`${code}\nreturn summariseSignals;`)();
const run = (price, breadth, options, flows, divergences = []) => summariseSignals({
  divergences, priceDirection: price, breadthDirection: breadth,
  positioningDirection: options, institutionalDirection: flows,
});

test('agreement says which way, so a rally and a selloff differ', () => {
  assert.equal(run(1, 1, 1, 1), 'Signals agree: price, breadth, options and FII/DII all point up');
  assert.equal(run(-1, -1, -1, -1), 'Signals agree: price, breadth, options and FII/DII all point down');
});

test('a missing input is not claimed as agreeing', () => {
  assert.equal(run(1, 1, 0, 0), 'Signals agree: price and breadth both point up');
  assert.equal(run(1, 0, 0, 0), 'Signals: not enough data to compare');
  assert.equal(run(0, 1, 1, 1), 'Signals: Nifty flat, nothing to compare');
});

test('every conflict is listed', () => {
  assert.equal(run(1, -1, -1, 1, ['Price up vs defensive options', 'Price up vs weak breadth']),
    'Signals conflict: Price up vs defensive options; Price up vs weak breadth');
});
