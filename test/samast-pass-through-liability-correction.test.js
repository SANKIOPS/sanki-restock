'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const correction = require('../modules/samast-pass-through-liability-correction');

function expense(id, date, amount, vendor, particulars, draftId, reference) {
  return { id, date, amount, vendor, particulars, nature: 'SAMAST', ledger: 'Legacy expense',
    account: 'IndusInd Bank 7883', status: 'paid', payments: [{ id: id + '/PAY-001', date, amount,
      account: 'IndusInd Bank 7883', bankReconciliationDraft: draftId, bankReconciliationRow: 'bank-0', proof: '/proof.png' }],
    reconciliationSource: { draftId, rowId: 'bank-0', bankReference: reference, bankDescription: particulars },
    billPhotos: ['/bill.png'] };
}
function store() {
  return { oneTimeMigrations: {}, expenses: {
    'EX-01722': expense('EX-01722', '2026-11-26', 21180, 'Tata power', 'PG/YIDS2740595146/B ILLDESK/Elec bill Upper Ground', 'BRD-POWER', 'YIDS2740595146'),
    'EX-01546': expense('EX-01546', '2026-11-15', 31000, 'Only Supplements', 'Only Supplements Token Money Return', 'BRD-TOKEN', '319242687522')
  }, rentals: { fees: [{ id: 'TF-IN', tenancyId: 'sheet-upper-ground', kind: 'pass_through', direction: 'receipt', amount: 21180,
    date: '2026-11-18', account: 'IndusInd Bank 7883', receiptId: 'REC-00641', purposeKind: 'electricity', purpose: 'Electricity', period: '2026-10', passThroughKey: 'EXACT-KEY', bankReconciliationEvidence: { reference: 'HSBCN32208806418' } }], activity: [] } };
}

test('reclassifies only the exact two finalized sources without changing their bank evidence', () => {
  const s = store(), before = {
    powerSource: JSON.stringify(s.expenses['EX-01722'].reconciliationSource),
    tokenSource: JSON.stringify(s.expenses['EX-01546'].reconciliationSource),
    powerPayment: { ...s.expenses['EX-01722'].payments[0] }, tokenPayment: { ...s.expenses['EX-01546'].payments[0] }
  };
  const result = correction.apply(s, { now: '2026-12-13T00:00:00.000Z' });
  assert.equal(result.changed, true);
  assert.equal(s.expenses['EX-01722'].ledger, 'Tenant Pass-through');
  assert.equal(s.expenses['EX-01722'].nonExpenseReimbursement, true);
  assert.equal(s.expenses['EX-01722'].balanceSheetOnly, true);
  assert.equal(s.expenses['EX-01546'].ledger, 'Refundable Tenant Token');
  assert.equal(s.expenses['EX-01546'].tenantLiabilityId, 'RTL-ONLY-SUPPLEMENTS-TOKEN-31000');
  assert.equal(s.expenses['EX-01546'].balanceSheetOnly, true);
  assert.equal(JSON.stringify(s.expenses['EX-01722'].reconciliationSource), before.powerSource);
  assert.equal(JSON.stringify(s.expenses['EX-01546'].reconciliationSource), before.tokenSource);
  for (const [saved, current] of [[before.powerPayment, s.expenses['EX-01722'].payments[0]], [before.tokenPayment, s.expenses['EX-01546'].payments[0]]]) {
    for (const field of ['id', 'date', 'amount', 'account', 'bankReconciliationDraft', 'bankReconciliationRow', 'proof']) assert.equal(current[field], saved[field]);
  }
  assert.deepEqual(s.rentals.passThroughSettlements.map(row => [row.amount, row.outstanding]), [[21180, 0]]);
  assert.equal(s.rentals.liabilities[0].receivedAmount, 31000);
  assert.equal(s.rentals.liabilities[0].settlements[0].amount, 31000);
  assert.equal(s.rentals.liabilities[0].sourceEvidenceStatus, 'owner_confirmed_source_pending');
  assert.equal(correction.apply(s).changed, false, 'the audited correction is idempotent');
});

test('fails closed when an amount or exact linked receipt is different', () => {
  const amountChanged = store(); amountChanged.expenses['EX-01722'].amount = 21181;
  assert.deepEqual(correction.apply(amountChanged), { changed: false, result: 'awaiting_exact_sources' });
  assert.equal(amountChanged.oneTimeMigrations[correction.MIGRATION], undefined);
  const receiptMissing = store(); receiptMissing.rentals.fees = [];
  assert.deepEqual(correction.apply(receiptMissing), { changed: false, result: 'awaiting_exact_sources' });
  assert.equal(receiptMissing.expenses['EX-01546'].ledger, 'Legacy expense');
});
