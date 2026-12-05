'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { verifiedPendingReconciliationAnchor } = require('../modules/reconciliation-opening');

function draft(id, from, to, openingBalance, closingBalance, validated = true) {
  return { id, summary: { from, to, openingBalance, closingBalance, validated } };
}

test('a validated consecutive unfinished closing anchors the next statement without posting it', () => {
  const earlier = draft('EARLIER', '2026-12-01', '2026-12-03', 758406.78, 690636.51);
  const current = draft('CURRENT', '2026-12-04', '2026-12-04', 690636.51, 661630.61);
  assert.deepEqual(verifiedPendingReconciliationAnchor([earlier, current], current), {
    cutoffDate: '2026-12-03', previousClosing: 690636.51, anchorSource: 'unfinished_statement',
    anchorRecordId: 'EARLIER', provisionalStatementAnchor: true
  });
});

test('a consecutive unfinished cutoff mismatch is blocked instead of rounded or adjusted', () => {
  const earlier = draft('EARLIER', '2026-12-01', '2026-12-03', 758406.78, 690666.01);
  const current = draft('CURRENT', '2026-12-04', '2026-12-04', 690636.51, 661630.61);
  const anchor = verifiedPendingReconciliationAnchor([earlier, current], current);
  assert.equal(anchor.anchorSource, 'unavailable');
  assert.equal(anchor.anchorConflict.type, 'pending_cutoff_balance_conflict');
  assert.equal(anchor.anchorConflict.difference, -29.5);
  assert.match(anchor.anchorConflict.message, /no balancing entry was created/i);
});

test('an unvalidated or ambiguous immediately preceding statement cannot become an opening anchor', () => {
  const current = draft('CURRENT', '2026-12-04', '2026-12-04', 500, 500);
  const unverified = draft('UNVERIFIED', '2026-12-03', '2026-12-03', 400, 500, false);
  assert.equal(verifiedPendingReconciliationAnchor([unverified, current], current).anchorConflict.type,
    'unverified_pending_opening_anchor');
  const one = draft('ONE', '2026-12-03', '2026-12-03', 400, 500);
  const two = draft('TWO', '2026-12-03', '2026-12-03', 400, 501);
  assert.equal(verifiedPendingReconciliationAnchor([one, two, current], current).anchorConflict.type,
    'ambiguous_pending_opening_anchor');
});

test('a date gap is never bridged by an unfinished balance', () => {
  const earlier = draft('EARLIER', '2026-12-01', '2026-12-01', 400, 500);
  const current = draft('CURRENT', '2026-12-04', '2026-12-04', 500, 500);
  assert.equal(verifiedPendingReconciliationAnchor([earlier, current], current).anchorSource, 'unavailable');
  assert.equal(verifiedPendingReconciliationAnchor([earlier, current], current).anchorConflict, undefined);
});
