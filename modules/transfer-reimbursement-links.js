'use strict';

// A settlement allocation is not another bank movement. The original transfer
// remains the sole cash entry, with its original proof and finalized bank link.
const connections = require('./expense-ledger-connections');
const cents = value => Math.round(Number(value || 0) * 100);
const postsMovement = payment => !payment.accountingExcluded && !payment.settledByTransferId;
const allocations = (store, id) => Object.values(store.expenses || {}).flatMap(expense =>
  (expense.reimbursementPayments || []).filter(payment => payment.settledByTransferId === id)
    .map(payment => ({ expenseId: expense.id, paymentId: payment.id, amount: Number(payment.amount) })));
const sourceReplacements = store => (store.reimbursementSourceReplacements || []).filter(record => record && record.status !== 'void');
const replacementForTransfer = (store, id) => sourceReplacements(store).find(record =>
  Object.values(record.transferIds || {}).some(transferId => transferId === id));
const replacementForPayment = (store, expenseId, paymentId) => sourceReplacements(store).find(record =>
  record.expenseId === expenseId && record.reimbursementPaymentId === paymentId);
const protectsTransfer = (store, id) => allocations(store, id).length > 0 || !!replacementForTransfer(store, id);
const protectsMovement = (store, id) => protectsTransfer(store,id) || sourceReplacements(store).some(record =>
  id === record.expenseId || id === record.expenseId + '/' + record.reimbursementPaymentId) || Object.values(store.expenses || {}).some(e =>
  (e.reimbursementPayments || []).some(p=>p.settledByTransferId) && (id===e.id || [...(e.payments||[]),...(e.reimbursementPayments||[])].some(p=>e.id+'/'+p.id===id)));

function prepare(store, bookKey) {
  const used = new Map(), requests = new Map();
  for (const expense of Object.values(store.expenses || {})) {
    const addRequest = (payment, undone) => {
      const requestId = payment?.transferAllocationRequestId;
      if (!requestId) return;
      if (!requests.has(requestId)) requests.set(requestId, []);
      requests.get(requestId).push({ expenseId: expense.id, payment, undone });
    };
    for (const payment of expense.reimbursementPayments || []) {
      addRequest(payment, false);
      if (!payment.settledByTransferId) continue;
      const id = payment.settledByTransferId;
      if (!used.has(id)) used.set(id, []);
      used.get(id).push({ expenseId: expense.id, paymentId: payment.id, amount: payment.amount });
    }
    for (const reversal of expense.reimbursementReversals || []) addRequest(reversal.payment, true);
  }
  return { used, requests, links: connections.finalizedLinks(store), bookKey,
    replacementTransfers: new Set(sourceReplacements(store).flatMap(record => Object.values(record.transferIds || {}))) };
}

function expenseEligibility(expense, pending) {
  if (!expense?.approvedAt || expense.accountingExcluded || expense.status === 'rejected' ||
      !['pending', 'partially_reimbursed'].includes(expense.reimbursementStatus) || !(cents(pending) > 0)) {
    return 'An approved reimbursement with an amount still due is required.';
  }
  if (!connections.claimantAccount(expense)) return 'The original payment must identify the account that funded this expense.';
  return '';
}

function validate(store, expense, transfer, pending, context) {
  if (!expense || !transfer) return { error: 'Expense or transfer not found.' };
  const error = expenseEligibility(expense, pending);
  if (error) return { error };
  const principal = cents(transfer.amount);
  const active = !transfer.accountingExcluded && !transfer.voided && !transfer.voidedAt && !transfer.reversedAt &&
    !transfer.deletedAt && !transfer.provisional && transfer.active !== false &&
    !['void', 'voided', 'reversed', 'deleted', 'cancelled', 'canceled', 'pending'].includes(transfer.status) &&
    ![transfer.reconciliationDraft, transfer.bankReconciliationDraft].some(id => id && store.bankReconciliationDrafts?.[id]);
  if (!Number.isSafeInteger(principal) || principal <= 0 || !active ||
      !['internal_transfer', 'reimbursement', 'owner_contribution', 'owner_withdrawal'].includes(transfer.classification) ||
      transfer.salaryAdvanceId || transfer.salaryAdvanceFunding || transfer.fundingTransferId || transfer.loanId ||
      transfer.creditCardId || transfer.creditCardPaymentId || transfer.gokwikPostingId || transfer.paytmTransactionId ||
      transfer.creditAbsorbedIntoOpeningAccounts?.length || transfer.openingBalanceTreatment ||
      transfer.routedThroughIntermediary || transfer.intermediary || transfer.settledThroughPaytm ||
      transfer.confirmedBankSplit && cents(transfer.confirmedBankSplit.principal) !== principal) {
    return { error: 'Choose an active direct transfer with verified principal.' };
  }
  const recipient = connections.claimantAccount(expense);
  if (recipient !== transfer.toAccount || transfer.fromAccount === recipient) {
    return { error: 'The transfer recipient must be the account that personally funded this expense.' };
  }
  if (context.replacementTransfers.has(transfer.id)) return { error: 'This transfer belongs to a reimbursement source replacement.' };
  const links = context.used.get(transfer.id) || [];
  const mirrors = transfer.reimbursementAllocations || [];
  const used = links.reduce((sum, allocation) => sum + cents(allocation.amount), 0);
  if (mirrors.length && (mirrors.length !== links.length || mirrors.some(item => !links.some(link =>
    link.expenseId === item.expenseId && link.paymentId === item.paymentId && cents(link.amount) === cents(item.amount))))) {
    return { error: 'The transfer has inconsistent reimbursement links and needs review.' };
  }
  const available = principal - used;
  if (!Number.isSafeInteger(available) || available <= 0 || links.some(item => cents(item.amount) <= 0)) {
    return { error: 'The full transfer principal is already allocated.' };
  }
  const sourceNature = transfer.fromNature || transfer.nature;
  const sourceKey = context.bookKey(sourceNature, transfer.fromAccount);
  // The receiving statement may also link the transfer. Only an exact source
  // debit can confirm the outgoing principal for this allocation.
  const sourceRows = (context.links.get(transfer.id) || []).filter(evidence =>
    evidence.key === sourceKey && cents(evidence.row.bank.debit) > 0 && !cents(evidence.row.bank.credit));
  if (sourceRows.length !== 1) return { error: 'A unique finalized debit on the paying account is required.' };
  const { row, record } = sourceRows[0], override = connections.movementOverride(store, transfer.id);
  const date = override?.bankDate && [record.id, record.draftId].includes(override.reconciliationDraft) ? override.bankDate : transfer.date;
  const bankDebit = cents(row.bank.debit), split = transfer.confirmedBankSplit;
  if (row.corrected || row.bank.reversal || row.ledger?.id !== transfer.id || bankDebit < principal ||
      split && bankDebit !== principal + cents(split.charge) || cents(row.ledger.debit) !== principal ||
      cents(row.ledger.credit) || row.bank.date !== date || /excluded|failed payment|timing difference/i.test(String(row.decision || ''))) {
    return { error: 'The finalized bank evidence must agree with this transfer’s source, direction, date and principal.' };
  }
  if (!transfer.bankStatementEvidence && !transfer.proof && !(transfer.proofs || []).some(Boolean)) {
    return { error: 'The existing transfer must retain payment proof.' };
  }
  return { transferId: transfer.id, amount: principal / 100, available: available / 100, date: row.bank.date,
    account: transfer.fromAccount, recipient, sourceNature, recordId: record.id, bankRowId: row.id,
    bankReference: row.bank.reference || transfer.bankReference || '' };
}

function apply(expense, transfer, plan, reason, by, at, requestId) {
  const payments = expense.reimbursementPayments || [];
  const history = payments.concat((expense.reimbursementReversals || []).map(r => r.payment).filter(Boolean));
  const seq = history.reduce((max, p) => Math.max(max, Number(String(p.id).replace(/^REIM-/, '')) || 0), 0) + 1;
  const id = 'REIM-' + String(seq).padStart(3, '0');
  const proofs = [...new Set([...(transfer.proofs || []), transfer.proof].filter(Boolean))];
  const payment = { id, amount: plan.amount, date: plan.date, account: plan.account, accountNatures: [plan.sourceNature],
    paymentType: 'Existing transfer', proof: proofs[0] || '', proofs, note: reason, paidBy: by, paidAt: at,
    settledByTransferId: transfer.id, ...(requestId ? { transferAllocationRequestId: requestId } : {}),
    transferAllocationEvidence: { recordId: plan.recordId, bankRowId: plan.bankRowId, bankReference: plan.bankReference, recipient: plan.recipient } };
  const previous = expense.reimbursementAmount == null ? payments.reduce((sum, item) => sum + cents(item.amount), 0) : cents(expense.reimbursementAmount);
  expense.reimbursementPayments = payments.concat(payment);
  expense.reimbursementAmount = (previous + cents(plan.amount)) / 100;
  transfer.reimbursementAllocations = [...(transfer.reimbursementAllocations?.length ? transfer.reimbursementAllocations : plan.previousAllocations || []),
    { expenseId: expense.id, paymentId: id, amount: plan.amount, reason, linkedBy: by, linkedAt: at }];
  return payment;
}

module.exports = { cents, postsMovement, allocations, sourceReplacements, replacementForTransfer, replacementForPayment, protectsTransfer, protectsMovement, prepare, expenseEligibility, validate, apply };
