'use strict';

// Owner-confirmed, identity-locked reclassification of two finalized SAMAST
// bank payments. Money, dates, accounts, proofs and reconciliation links stay
// untouched; only their accounting treatment and liability trail change.
const MIGRATION = 'samast-nvikk-power-and-only-token-balance-sheet-v1';
const clone = value => JSON.parse(JSON.stringify(value));
const money = value => Math.round(Number(value || 0) * 100) / 100;
const list = value => Array.isArray(value) ? value : [];

function exactExpense(store, spec) {
  const expense = store.expenses && store.expenses[spec.id];
  const payment = expense && list(expense.payments).find(item => item.id === spec.paymentId);
  if (!expense || !payment || expense.nature !== 'SAMAST' || expense.date !== spec.date ||
    expense.vendor !== spec.vendor || expense.particulars !== spec.particulars ||
    expense.account !== 'IndusInd Bank 7883' || payment.account !== 'IndusInd Bank 7883' ||
    payment.date !== spec.date || money(expense.amount) !== spec.amount || money(payment.amount) !== spec.amount ||
    !expense.reconciliationSource || !expense.reconciliationSource.draftId || !expense.reconciliationSource.rowId ||
    payment.bankReconciliationDraft !== expense.reconciliationSource.draftId ||
    payment.bankReconciliationRow !== expense.reconciliationSource.rowId) return null;
  return { expense, payment };
}

function history(expense, now, action, before, after, note) {
  expense.auditHistory = list(expense.auditHistory);
  if (!expense.auditHistory.some(item => item && item.migration === MIGRATION && item.action === action)) {
    expense.auditHistory.push({ at: now, by: 'gaganlambasanki', action, migration: MIGRATION, before, after, note });
  }
}

function apply(store, options = {}) {
  const now = String(options.now || new Date().toISOString());
  store.oneTimeMigrations = store.oneTimeMigrations || {};
  if (store.oneTimeMigrations[MIGRATION]) return { changed: false, result: store.oneTimeMigrations[MIGRATION] };
  const power = exactExpense(store, { id: 'EX-01722', paymentId: 'EX-01722/PAY-001', date: '2026-11-26', amount: 21180,
    vendor: 'Tata power', particulars: 'PG/YIDS2740595146/B ILLDESK/Elec bill Upper Ground' });
  const token = exactExpense(store, { id: 'EX-01546', paymentId: 'EX-01546/PAY-001', date: '2026-11-15', amount: 31000,
    vendor: 'Only Supplements', particulars: 'Only Supplements Token Money Return' });
  const rentals = store.rentals;
  const receiptFee = rentals && list(rentals.fees).find(item => item && !item.reversedAt &&
    item.receiptId === 'REC-00641' && item.tenancyId === 'sheet-upper-ground' && item.kind === 'pass_through' &&
    item.direction === 'receipt' && money(item.amount) === 21180 && item.purposeKind === 'electricity' &&
    item.period === '2026-10' && item.passThroughKey);
  if (!power || !token || !rentals || !receiptFee) return { changed: false, result: 'awaiting_exact_sources' };

  const powerBefore = { ledger: power.expense.ledger, nonExpenseReimbursement: power.expense.nonExpenseReimbursement,
    balanceSheetOnly: power.expense.balanceSheetOnly };
  const powerLink = { tenancyId: 'sheet-upper-ground', rentalKind: 'pass_through',
    tenantPassThrough: true, tenantPassThroughKey: receiptFee.passThroughKey,
    tenantPassThroughPurpose: receiptFee.purpose, tenantPassThroughPurposeKind: receiptFee.purposeKind,
    tenantPassThroughPeriod: receiptFee.period, balanceSheetOnly: true };
  Object.assign(power.expense, powerLink, { ledger: 'Tenant Pass-through', nonExpenseReimbursement: true });
  Object.assign(power.payment, powerLink);
  history(power.expense, now, 'SAMAST_TENANT_PASS_THROUGH_RECLASSIFIED', powerBefore,
    { ledger: power.expense.ledger, receiptId: receiptFee.receiptId, passThroughKey: receiptFee.passThroughKey },
    'Nvikk had already reimbursed this exact electricity amount. The collection and Tata payment are a balance-sheet pass-through and do not affect SAMAST profit.');

  rentals.passThroughSettlements = list(rentals.passThroughSettlements);
  const passThroughId = 'PTS-NVIKK-ELECTRICITY-2026-10-21180';
  if (!rentals.passThroughSettlements.some(item => item && item.id === passThroughId)) {
    rentals.passThroughSettlements.push({ id: passThroughId, tenancyId: 'sheet-upper-ground',
      tenant: 'Nvikk Beauty Private Ltd.', kind: 'electricity', period: '2026-10', amount: 21180,
      passThroughKey: receiptFee.passThroughKey,
      collection: { receiptId: receiptFee.receiptId, date: receiptFee.date, account: receiptFee.account,
        reference: receiptFee.bankReconciliationEvidence && receiptFee.bankReconciliationEvidence.reference || '' },
      payment: { expenseId: power.expense.id, paymentId: power.payment.id, date: power.payment.date,
        account: power.payment.account, reference: power.expense.reconciliationSource.bankReference || '' },
      outstanding: 0, createdAt: now, createdBy: 'gaganlambasanki', source: 'owner_confirmed_exact_records' });
  }

  const tokenBefore = { ledger: token.expense.ledger, nonExpenseReimbursement: token.expense.nonExpenseReimbursement,
    balanceSheetOnly: token.expense.balanceSheetOnly };
  const liabilityId = 'RTL-ONLY-SUPPLEMENTS-TOKEN-31000';
  const tokenLink = { tenancyId: 'sheet-second', tenantLiabilityId: liabilityId,
    liabilityKind: 'refundable_token', balanceSheetOnly: true };
  Object.assign(token.expense, tokenLink, { ledger: 'Refundable Tenant Token', nonExpenseReimbursement: true });
  Object.assign(token.payment, tokenLink);
  history(token.expense, now, 'SAMAST_REFUNDABLE_TOKEN_RETURN_RECLASSIFIED', tokenBefore,
    { ledger: token.expense.ledger, tenantLiabilityId: liabilityId },
    'Only Supplements token money was previously received and was refundable until returned. This is a liability settlement, not a SAMAST expense.');

  rentals.liabilities = list(rentals.liabilities);
  if (!rentals.liabilities.some(item => item && item.id === liabilityId)) {
    rentals.liabilities.push({ id: liabilityId, tenancyId: 'sheet-second', tenant: 'Only Supplements',
      kind: 'refundable_token', label: 'Only Supplements token money', receivedAmount: 31000,
      receivedDate: '', receivedBefore: '2026-11-15',
      sourceEvidenceStatus: 'owner_confirmed_source_pending',
      sourceEvidenceNote: 'Owner confirmed the earlier token receipt; its exact bank/cash source is not linked, so no receipt date or bank movement was invented.',
      settlements: [{ id: 'RTLSET-ONLY-SUPPLEMENTS-2026-11-15', expenseId: token.expense.id,
        paymentId: token.payment.id, amount: 31000, date: token.payment.date, account: token.payment.account,
        reference: token.expense.reconciliationSource.bankReference || '',
        draftId: token.expense.reconciliationSource.draftId, rowId: token.expense.reconciliationSource.rowId }],
      createdAt: now, createdBy: 'gaganlambasanki' });
  }

  rentals.activity = list(rentals.activity);
  rentals.activity.push({ at: now, by: 'gaganlambasanki', action: 'samast_balance_sheet_reclassification',
    detail: 'Linked Nvikk ₹21,180 electricity collection/payment as a settled tenant pass-through and Only Supplements ₹31,000 token return as a settled refundable liability. Bank evidence, amounts, dates and reconciliations were preserved.' });
  rentals.revision = (Number(rentals.revision) || 0) + 1;
  store.rentals = rentals;
  store.oneTimeMigrations[MIGRATION] = { appliedAt: now, result: 'reclassified',
    expenseIds: [power.expense.id, token.expense.id], receiptId: receiptFee.receiptId,
    passThroughSettlementId: passThroughId, tenantLiabilityId: liabilityId,
    pnlEffect: 0, bankMovementsChanged: false, reconciliationLinksChanged: false };
  return { changed: true, result: clone(store.oneTimeMigrations[MIGRATION]) };
}

module.exports = { MIGRATION, apply };
