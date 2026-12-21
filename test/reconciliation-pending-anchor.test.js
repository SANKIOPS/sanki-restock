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

test('a consecutive unfinished mismatch is not promoted into negative evidence', () => {
  const earlier = draft('EARLIER', '2026-12-01', '2026-12-03', 758406.78, 690666.01);
  const current = draft('CURRENT', '2026-12-04', '2026-12-04', 690636.51, 661630.61);
  const anchor = verifiedPendingReconciliationAnchor([earlier, current], current);
  assert.equal(anchor.anchorSource, 'unavailable');
  assert.equal(anchor.anchorConflict, undefined);
});

test('an unvalidated or ambiguous immediately preceding statement cannot become an opening anchor', () => {
  const current = draft('CURRENT', '2026-12-04', '2026-12-04', 500, 500);
  const unverified = draft('UNVERIFIED', '2026-12-03', '2026-12-03', 400, 500, false);
  assert.equal(verifiedPendingReconciliationAnchor([unverified, current], current).anchorConflict, undefined);
  const one = draft('ONE', '2026-12-03', '2026-12-03', 400, 500);
  const two = draft('TWO', '2026-12-03', '2026-12-03', 400, 501);
  assert.equal(verifiedPendingReconciliationAnchor([one, two, current], current).anchorConflict, undefined);
});

test('a date gap is never bridged by an unfinished balance', () => {
  const earlier = draft('EARLIER', '2026-12-01', '2026-12-01', 400, 500);
  const current = draft('CURRENT', '2026-12-04', '2026-12-04', 500, 500);
  assert.equal(verifiedPendingReconciliationAnchor([earlier, current], current).anchorSource, 'unavailable');
  assert.equal(verifiedPendingReconciliationAnchor([earlier, current], current).anchorConflict, undefined);
});

test('7883 uses exact validated IndusInd running-balance continuity across a no-movement date gap', () => {
  const earlier = draft('BRD-1796134881578-153ddb', '2026-11-30', '2026-11-30', 16051.45, 15676.45);
  const current = draft('BRD-1796716398912-3de3a2', '2026-12-02', '2026-12-07', 15676.45, 10746.45);
  earlier.summary.format = current.summary.format = 'IndusInd Privilege savings PDF';
  assert.deepEqual(verifiedPendingReconciliationAnchor([earlier, current], current), {
    cutoffDate: '2026-11-30', previousClosing: 15676.45, anchorSource: 'unfinished_statement',
    anchorRecordId: earlier.id, provisionalStatementAnchor: true,
    statementGapBeforeOpening: { after: '2026-11-30', before: '2026-12-02' },
  });
});

test('7883 keeps the latest reviewed close and reports the exact uncovered statement gap', () => {
  const earlier = draft('BRD-1796815903995', '2026-12-08', '2026-12-08', 10746.45, 193751.45);
  const current = draft('BRD-1797090567448', '2026-12-11', '2026-12-11', 272427.12, 243687.12);
  earlier.summary.format = current.summary.format = 'IndusInd Privilege savings PDF';
  assert.deepEqual(verifiedPendingReconciliationAnchor([earlier, current], current), {
    cutoffDate: '2026-12-08', previousClosing: 193751.45, anchorSource: 'unfinished_statement',
    anchorRecordId: earlier.id, provisionalStatementAnchor: true,
    statementGapBeforeOpening: { after: '2026-12-08', before: '2026-12-11' },
    anchorConflict: {
      type: 'unfinished_statement_opening_gap', cutoffDate: '2026-12-08', statementFrom: '2026-12-11',
      previousClosing: 193751.45, statementOpening: 272427.12, difference: 78675.67,
      message: 'Bank movement after 2026-12-08 and before 2026-12-11 is not covered: the previous reviewed statement closes at 193751.45, but this statement opens at 272427.12 (difference 78675.67). Upload the statement covering that period or a cumulative statement containing those rows; no balancing entry was created.',
    },
  });
});

test('8181 chains two separately reviewed same-day IndusInd statement parts in creation order', () => {
  const earlier = draft('BRD-1796640126008-b08464', '2026-12-07', '2026-12-07', 781.61, 541.01);
  const current = draft('BRD-1796727636657-334eab', '2026-12-07', '2026-12-08', 541.01, 188.65);
  earlier.createdAt = '2026-12-07T12:00:00.000Z';
  current.createdAt = '2026-12-08T07:00:00.000Z';
  earlier.summary.format = current.summary.format = 'IndusInd mobile PDF';
  earlier.transactions = [{ date: '2026-12-07', reference: '634143225123', debit: 273, credit: 0, balance: 541.01 }];
  current.transactions = [{ date: '2026-12-07', reference: '634147807012', debit: 179, credit: 0, balance: 362.01 }];
  assert.deepEqual(verifiedPendingReconciliationAnchor([earlier, current], current), {
    cutoffDate: '2026-12-07', previousClosing: 541.01, anchorSource: 'unfinished_statement',
    anchorRecordId: earlier.id, provisionalStatementAnchor: true, sameDayStatementContinuation: true,
  });
});

test('8181 uses the tail of multiple earlier same-day statement parts instead of the finalized-day anchor', () => {
  const first = draft('BRD-1796827776818-1affa5', '2026-12-09', '2026-12-09', 5497.65, 5216.65);
  const second = draft('BRD-1796830648638-f4f718', '2026-12-09', '2026-12-09', 5216.65, 5254.65);
  const current = draft('BRD-1797851780657-ef72d7', '2026-12-09', '2026-12-18', 5254.65, 44.73);
  first.createdAt = '2026-12-09T08:00:00.000Z';
  second.createdAt = '2026-12-09T09:00:00.000Z';
  current.createdAt = '2026-12-18T09:00:00.000Z';
  first.summary.format = second.summary.format = current.summary.format = 'IndusInd mobile PDF';
  first.transactions = [{ date: '2026-12-09', reference: 'first-physical-row', debit: 19281, credit: 19000, balance: 5216.65 }];
  second.transactions = [{ date: '2026-12-09', reference: 'second-physical-row', debit: 0, credit: 38, balance: 5254.65 }];
  current.transactions = [{ date: '2026-12-10', reference: 'later-physical-row', debit: 5209.92, credit: 0, balance: 44.73 }];

  assert.deepEqual(verifiedPendingReconciliationAnchor([first, second, current], current), {
    cutoffDate: '2026-12-09', previousClosing: 5254.65, anchorSource: 'unfinished_statement',
    anchorRecordId: second.id, provisionalStatementAnchor: true,
    anchorChainRecordIds: [first.id, second.id], sameDayStatementContinuation: true,
  });
});

test('multiple same-day statement parts remain unavailable when their physical chain is broken', () => {
  const first = draft('FIRST', '2026-12-09', '2026-12-09', 5497.65, 5216.65);
  const broken = draft('BROKEN', '2026-12-09', '2026-12-09', 5217.65, 5254.65);
  const current = draft('CURRENT', '2026-12-09', '2026-12-18', 5254.65, 44.73);
  first.createdAt = '2026-12-09T08:00:00.000Z';
  broken.createdAt = '2026-12-09T09:00:00.000Z';
  current.createdAt = '2026-12-18T09:00:00.000Z';
  first.summary.format = broken.summary.format = current.summary.format = 'IndusInd mobile PDF';
  first.transactions = [{ date: '2026-12-09', reference: 'first', debit: 281, credit: 0, balance: 5216.65 }];
  broken.transactions = [{ date: '2026-12-09', reference: 'broken', debit: 0, credit: 37, balance: 5254.65 }];
  current.transactions = [{ date: '2026-12-10', reference: 'later', debit: 1, credit: 0, balance: 5253.65 }];

  assert.equal(verifiedPendingReconciliationAnchor([first, broken, current], current).anchorSource, 'unavailable');
});

test('same-day drafts are not chained without strict creation order and disjoint physical rows', () => {
  const earlier = draft('EARLIER', '2026-12-07', '2026-12-07', 781.61, 541.01);
  const current = draft('CURRENT', '2026-12-07', '2026-12-08', 541.01, 188.65);
  earlier.summary.format = current.summary.format = 'IndusInd mobile PDF';
  earlier.createdAt = current.createdAt = '2026-12-08T07:00:00.000Z';
  earlier.transactions = current.transactions = [{ date: '2026-12-07', reference: 'same', debit: 1, credit: 0, balance: 541.01 }];
  assert.equal(verifiedPendingReconciliationAnchor([earlier, current], current).anchorSource, 'unavailable');
});
