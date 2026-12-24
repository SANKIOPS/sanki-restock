'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sanki-bank-approval-queue-'));
process.env.DATA_PATH = path.join(tempDir, 'data.json');
const expenseFile = path.join(tempDir, 'expenses.json');
fs.writeFileSync(expenseFile, '{}');
const { router, createBankReconciliationDraft, restoreCombinedPendingReconciliationPeriods,
  trimCumulativeDraftAfterPendingApproval, applyIndus7883Nov29NamitaTransferReconciliationRepair } = require('../modules/expenses');

const clone = value => JSON.parse(JSON.stringify(value));
const read = () => JSON.parse(fs.readFileSync(expenseFile, 'utf8'));
const write = value => fs.writeFileSync(expenseFile, JSON.stringify(value));
const owner = { role: 'owner', roles: ['owner'], username: 'owner-user', permissions: {} };
const reviewer = { role: 'admin', roles: ['admin'], username: 'prashant', permissions: { personalAccounting: true } };
let baseline;

function invoke(method, route, { body = {}, query = {}, user = owner } = {}) {
  return new Promise((resolve, reject) => {
    let status = 200, done = false;
    const finish = value => { if (!done) { done = true; resolve({ status, body: value }); } };
    const req = { method, path: route, url: route, originalUrl: route, baseUrl: '', body, query, params: {},
      headers: {}, get: () => '', ip: '127.0.0.1', user };
    const res = { statusCode: 200, headersSent: false,
      status(code) { status = code; this.statusCode = code; return this; },
      setHeader() {}, getHeader() {}, removeHeader() {},
      json(value) { this.headersSent = true; finish(value); return this; },
      send(value) { this.headersSent = true; finish(value); return this; },
      end: finish };
    try { router.handle(req, res, error => error ? reject(error) : finish(undefined)); }
    catch (error) { reject(error); }
  });
}

test.before(async () => {
  assert.equal((await invoke('GET', '/api/expenses/config')).status, 200);
  baseline = read();
});
test.after(() => fs.rmSync(tempDir, { recursive: true, force: true }));

function draft(id, nature, account, from, to) {
  return { id, nature, account, transactions: [], resolutions: {}, matchingPolicy: 'balanced_date_amount_v5',
    summary: { from, to, openingBalance: 0, closingBalance: 0, totalDebits: 0, totalCredits: 0, validated: true },
    createdBy: reviewer.username, createdAt: from + 'T10:00:00.000Z', expiresAt: '2099-12-31T00:00:00.000Z' };
}

function seed(nature, account) {
  const earlier = draft('BRD-EARLIER-' + nature, nature, account, '2098-01-01', '2098-01-01');
  const later = draft('BRD-LATER-' + nature, nature, account, '2098-01-02', '2098-01-02');
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [],
    paytmSettlements: [], paytmPayoutPostings: [], bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {},
    bankReconciliationApprovals: {}, bankReconciliationDrafts: { [earlier.id]: earlier, [later.id]: later },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  return { earlier, later };
}

test('scoped Prashant submits business statements but cannot self-approve or access Personal', async () => {
  const user={username:'prashant',roles:['accounting','samast_accounting'],permissions:{businessAccounting:true,personalAccounting:false}};
  const {earlier}=seed('SANKI','Axis Bank 3448');
  const first=await invoke('POST','/api/expenses/bank-statements/finalize',{body:{draftId:earlier.id},user});
  assert.equal(first.status,202);assert.equal(first.body.approvalPending,true);
  const retry=await invoke('POST','/api/expenses/bank-statements/finalize',{body:{draftId:earlier.id,approveRequestId:first.body.approval.id,approveCurrentState:true},user});
  assert.equal(retry.status,202);assert.equal(retry.body.approvalPending,true);
  assert.equal(read().bankReconciliationApprovals[first.body.approval.id].status,'pending');
  assert.deepEqual(read().bankStatements,{});
  const personal=seed('PERSONAL','ICICI Bank 0993');
  assert.equal((await invoke('POST','/api/expenses/bank-statements/finalize',{body:{draftId:personal.earlier.id},user})).status,403);
});

for (const scope of [
  { nature: 'SANKI', account: 'Axis Bank 3448', label: 'business' },
  { nature: 'PERSONAL', account: 'ICICI Bank 0993', label: 'personal' }
]) {
  test(scope.label + ' reconciliation requires Owner approval in strict oldest-first order', async () => {
    const { earlier, later } = seed(scope.nature, scope.account);
    const second = await invoke('POST', '/api/expenses/bank-statements/finalize', { body: { draftId: later.id }, user: reviewer });
    assert.equal(second.status, 409, JSON.stringify(second.body));
    assert.equal(second.body.approvalOrderRequired, true);
    assert.equal(second.body.earlierDraftId, earlier.id);
    assert.match(second.body.error, /approve and finalize the earlier reconciliation/i);
    assert.deepEqual(read().bankStatements, {}, 'a later period must neither request approval nor post accounting');

    const first = await invoke('POST', '/api/expenses/bank-statements/finalize', { body: { draftId: earlier.id }, user: reviewer });
    assert.equal(first.status, 202, JSON.stringify(first.body));
    assert.equal(first.body.approvalPending, true);
    assert.deepEqual(read().bankStatements, {}, 'submission must not post accounting');

    const view = await invoke('GET', '/api/expenses/bank-statements', {
      query: { nature: scope.nature, account: scope.account }, user: reviewer
    });
    assert.equal(view.status, 200, JSON.stringify(view.body));
    assert.equal(view.body.draft.draftId, earlier.id, 'the oldest unfinished period opens by default');
    assert.equal(view.body.draft.workflowStatus, 'waiting_approval');
    assert.deepEqual(view.body.draftOptions.map(item => item.status), ['waiting_approval', 'in_progress']);
    assert.equal(view.body.draftQueue.length, 2);
    assert.equal(view.body.draftQueue.every(item => item.inlineView === null), true, 'periods are not combined into one review table');
    assert.equal(view.body.autoFinalizeDraftId, '');

    const approveFirst = await invoke('POST', '/api/expenses/bank-statements/finalize', {
      body: { draftId: earlier.id, approveRequestId: first.body.approval.id, approveCurrentState: true }, user: owner
    });
    assert.equal(approveFirst.status, 200, JSON.stringify(approveFirst.body));
    assert.equal(approveFirst.body.autoFinalizeDraftId, '');
    const secondRequest = await invoke('POST', '/api/expenses/bank-statements/finalize', {
      body: { draftId: later.id }, user: reviewer
    });
    assert.equal(secondRequest.status, 202, JSON.stringify(secondRequest.body));
    assert.equal(secondRequest.body.approvalPending, true);
    const approveSecond = await invoke('POST', '/api/expenses/bank-statements/finalize', {
      body: { draftId: later.id, approveRequestId: secondRequest.body.approval.id, approveCurrentState: true }, user: owner
    });
    assert.equal(approveSecond.status, 200, JSON.stringify(approveSecond.body));
    const saved = read();
    assert.equal(saved.bankReconciliationDrafts[earlier.id], undefined);
    assert.equal(saved.bankReconciliationDrafts[later.id], undefined);
    assert.equal(saved.bankReconciliationApprovals[first.body.approval.id].status, 'approved');
    assert.equal(saved.bankReconciliationApprovals[secondRequest.body.approval.id].status, 'approved');
  });
}

test('ordinary statement upload is blocked while the account has an unfinished reconciliation', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0993', { earlier } = seed(nature, account), before = clone(read());
  const csv = path.join(tempDir, 'blocked-next-period.csv');
  fs.writeFileSync(csv, 'Date,Narration,Reference,Debit,Credit,Balance\n2098-01-03,Next receipt,NEXT-100,,100,100\n');
  const result = await createBankReconciliationDraft({ filePath: csv, originalName: 'blocked-next-period.csv', account, nature,
    username: reviewer.username, device: 'Web' });
  assert.equal(result.success, false, JSON.stringify(result));
  assert.equal(result.approvalRequired, true);
  assert.equal(result.draftId, earlier.id);
  assert.match(result.error, /approve and finalize the existing reconciliation/i);
  assert.equal(fs.existsSync(csv), false, 'the rejected temporary upload is cleaned up');
  assert.deepEqual(read().bankReconciliationDrafts, before.bankReconciliationDrafts, 'no existing period or decision is changed');
});

test('an ordinary cumulative upload may add only a proven uncovered tail while approval stays oldest-first', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0993';
  const earlier = { ...draft('BRD-CUMULATIVE-UPLOAD-EARLIER', nature, account, '2098-01-01', '2098-01-01'),
    transactions: [{ date: '2098-01-01', description: 'Protected receipt', reference: 'OLD-100', debit: 0, credit: 100, balance: 100 }],
    summary: { from: '2098-01-01', to: '2098-01-01', openingBalance: 0, closingBalance: 100, totalDebits: 0, totalCredits: 100, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [],
    paytmSettlements: [], paytmPayoutPostings: [], bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {},
    bankReconciliationApprovals: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'safe-cumulative-tail.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-01-01,Protected receipt,OLD-100,,100,100',
    '2098-01-02,Uncovered receipt,NEW-50,,50,150'
  ].join('\n') + '\n');

  const result = await createBankReconciliationDraft({ filePath: csv, originalName: 'safe-cumulative-tail.csv', account, nature,
    username: reviewer.username, device: 'Web' });
  assert.equal(result.success, true, JSON.stringify(result));
  assert.equal(result.separateFromPendingApproval, true);
  assert.equal(result.cumulativeStatementTrim.retainedRows, 1);
  const saved = read(), continuation = saved.bankReconciliationDrafts[result.draft.id];
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier, 'the protected preview remains byte-for-byte unchanged');
  assert.deepEqual(continuation.transactions.map(row => row.reference), ['NEW-50']);
  assert.deepEqual(continuation.queuedAfterApprovalDraftIds, [earlier.id]);
  assert.deepEqual(saved.bankStatements, {}, 'a safe supplemental upload never posts accounting');
});

test('an ordinary cumulative upload cannot revise the protected cutoff while approval is pending', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0993';
  const earlier = { ...draft('BRD-CUMULATIVE-CONFLICT-EARLIER', nature, account, '2098-01-01', '2098-01-01'),
    transactions: [{ date: '2098-01-01', description: 'Protected receipt', reference: 'OLD-100', debit: 0, credit: 100, balance: 100 }],
    summary: { from: '2098-01-01', to: '2098-01-01', openingBalance: 0, closingBalance: 100, totalDebits: 0, totalCredits: 100, validated: true } };
  const store = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [],
    bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [],
    bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationApprovals: {},
    bankReconciliationDrafts: { [earlier.id]: earlier }, openingBalances: { [account]: 0 },
    openingBalancesByNature: { [nature]: { [account]: 0 } }, physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0 });
  write(store);
  const csv = path.join(tempDir, 'unsafe-cumulative-cutoff.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-01-01,Revised protected receipt,OLD-100,,90,90',
    '2098-01-02,Uncovered receipt,NEW-50,,50,140'
  ].join('\n') + '\n');

  const result = await createBankReconciliationDraft({ filePath: csv, originalName: 'unsafe-cumulative-cutoff.csv', account, nature,
    username: reviewer.username, device: 'Web' });
  assert.equal(result.success, false, JSON.stringify(result));
  assert.equal(result.approvalRequired, true);
  assert.match(result.error, /changes the protected cutoff balance/i);
  assert.equal(fs.existsSync(csv), false);
  assert.deepEqual(read().bankReconciliationDrafts, { [earlier.id]: earlier });
});

test('same-day saved periods also require oldest-created-first approval', async () => {
  const nature = 'SANKI', account = 'IndusInd Bank 8181', { earlier, later } = seed(nature, account), store = read();
  later.summary.from = earlier.summary.from; later.summary.to = earlier.summary.to;
  later.createdAt = '2098-01-01T11:00:00.000Z'; store.bankReconciliationDrafts[later.id] = later; write(store);
  const response = await invoke('POST', '/api/expenses/bank-statements/finalize', { body: { draftId: later.id }, user: owner });
  assert.equal(response.status, 409, JSON.stringify(response.body));
  assert.equal(response.body.approvalOrderRequired, true);
  assert.equal(response.body.earlierDraftId, earlier.id);
});

test('a legacy queued approval becomes pending and requires explicit Owner confirmation', async () => {
  const nature = 'SANKI', account = 'Axis Bank 3448', { earlier, later } = seed(nature, account), store = read();
  delete store.bankReconciliationDrafts[earlier.id];
  store.bankReconciliationApprovals.QUEUED = { id: 'QUEUED', draftId: later.id, nature, account,
    from: later.summary.from, to: later.summary.to, status: 'approved_queued', requestedBy: reviewer.username,
    requestedAt: '2098-01-02T12:00:00.000Z', approvedBy: owner.username,
    approvedAt: '2098-01-02T13:00:00.000Z', bankAmountAuthorityFingerprint: 'evidence-that-no-longer-matches',
    ownerPersonalTransferFingerprint: '', gokwikFingerprint: '' };
  write(store);
  const view = await invoke('GET', '/api/expenses/bank-statements', { query: { nature, account }, user: owner });
  assert.equal(view.status, 200, JSON.stringify(view.body));
  assert.equal(view.body.draft.workflowStatus, 'waiting_approval');
  assert.equal(view.body.draft.finalizationApproval.status, 'pending');
  assert.equal(view.body.autoFinalizeDraftId, '');
  const blocked = await invoke('POST', '/api/expenses/bank-statements/finalize', {
    body: { draftId: later.id, postApprovedQueue: true }, user: owner
  });
  assert.equal(blocked.status, 409, JSON.stringify(blocked.body));
  assert.equal(blocked.body.approvalRequired, true);
  const response = await invoke('POST', '/api/expenses/bank-statements/finalize', {
    body: { draftId: later.id, approveRequestId: 'QUEUED', approveCurrentState: true }, user: owner
  });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const saved = read();
  assert.equal(saved.bankReconciliationApprovals.QUEUED.status, 'approved');
  assert.equal(saved.bankReconciliationDrafts[later.id], undefined);
});

test('the ledger screen explains the approval-first workflow without automatic posting', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /Waiting for Owner approval/);
  assert.match(html, /approve oldest first/i);
  assert.match(html, /oldest unfinished period must be finalized with Owner approval/i);
  assert.match(html, /Pending reconciliation periods — oldest first/);
  assert.match(html, /no period will post automatically/i);
  assert.doesNotMatch(html, /Owner approved — queued/);
  assert.doesNotMatch(html, /function postApprovedBankQueue/);
  assert.doesNotMatch(html, /Combined unfinished reconciliation/);
  assert.doesNotMatch(html, /no second approval/i);
  assert.match(html, /Continuity balances need evidence/);
  assert.match(html, /No adjustment was created; final posting is blocked/);
});

function finalizedBook(to, closingBalance, { deferred = false } = {}) {
  const record = { id: 'REC-' + to, draftId: 'FINAL-' + to, from: to, to,
    statementSummary: { from: to, to, openingBalance: closingBalance, closingBalance, totalDebits: 0,
      totalCredits: 0, validated: true }, closingBalance, ledgerClosingBalance: deferred ? closingBalance + 100 : closingBalance,
    balanceDifference: deferred ? -100 : 0, balanceReconciled: !deferred,
    reconciled: !deferred, closingBalanceDeferred: deferred, reconciliationBankCoverageComplete: false,
    reconciliationRows: [], carriedReconciliationRows: [] };
  return { reconciledThrough: to, imports: [record], transactions: {}, lastReconciliation: {
    draftId: record.draftId, through: to, closingBalance, ledgerClosingBalance: record.ledgerClosingBalance,
    balanceDifference: record.balanceDifference, balanceReconciled: !deferred,
    reconciled: !deferred, closingBalanceDeferred: deferred
  } };
}

test('7883 finalized-to-draft gap is reported as missing statement coverage, not an opening adjustment', async () => {
  const nature = 'SAMAST', account = 'IndusInd Bank 7883';
  const current = { ...draft('BRD-1797090567448-f6d04d', nature, account, '2098-12-11', '2098-12-11'),
    transactions: [
      { date: '2098-12-11', description: 'BSES payment', reference: '222579677880', debit: 17450, credit: 0, balance: 254977.12 },
      { date: '2098-12-11', description: 'Tata power', reference: 'YIDS2743844572', debit: 11290, credit: 0, balance: 243687.12 },
    ],
    summary: { format: 'IndusInd Privilege savings PDF', from: '2098-12-11', to: '2098-12-11',
      openingBalance: 272427.12, closingBalance: 243687.12, totalDebits: 28740, totalCredits: 0,
      openingBalanceInferred: true, validated: true } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [],
    reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {},
    loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [], bankDateOverrides: {},
    bankReconciliationLinks: {}, bankStatements: { [account]: finalizedBook('2098-12-08', 193751.45) },
    bankReconciliationDrafts: { [current.id]: current }, bankReconciliationApprovals: {},
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0 });
  write(state);
  const response = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: current.id }, user: reviewer
  });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const view = response.body.draft, conflict = view.reconciliationConflicts.find(item => item.type === 'unfinished_statement_opening_gap');
  assert.ok(conflict, JSON.stringify(view.reconciliationConflicts));
  assert.equal(conflict.cutoffDate, '2098-12-08');
  assert.equal(conflict.statementFrom, '2098-12-11');
  assert.equal(conflict.protectedOpening, 193751.45);
  assert.equal(conflict.statementOpening, 272427.12);
  assert.equal(conflict.difference, 78675.67, JSON.stringify({ conflict, opening: view.currentOpening,
    carryForwardNet: view.carryForwardNet, carryForwardMovements: view.carryForwardMovements }));
  assert.match(conflict.message, /Upload the statement covering that period/);
  assert.equal(view.currentOpening, 193751.45);
  assert.notEqual(view.balanceDifference, 0);
  assert.equal(view.canFinalize, false);
});

test('a missing finalized-to-pending statement can be inserted without changing later saved reviews', async () => {
  const nature = 'SAMAST', account = 'IndusInd Bank 7883';
  const later = { ...draft('BRD-LATER-7883', nature, account, '2026-12-11', '2026-12-11'),
    transactions: [{ date: '2026-12-11', description: 'Later payment', reference: 'LATER-10', debit: 10, credit: 0, balance: 140 }],
    summary: { format: 'CSV', from: '2026-12-11', to: '2026-12-11', openingBalance: 150,
      closingBalance: 140, totalDebits: 10, totalCredits: 0, validated: true },
    resolutions: { 'bank-0': { action: 'exclude', reason: 'Saved later decision', by: reviewer.username } } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [],
    reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {},
    loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [], bankDateOverrides: {},
    bankReconciliationLinks: {}, bankStatements: { [account]: finalizedBook('2026-12-08', 100) },
    bankReconciliationDrafts: { [later.id]: later }, bankReconciliationApprovals: {},
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0 });
  write(state);
  const csv = path.join(tempDir, '7883-missing-dec-9-10.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2026-12-09,Missing receipt,GAP-60,,60,160',
    '2026-12-10,Missing payment,GAP-10,10,,150'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: '7883-missing-dec-9-10.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.insertedGapDraft, true);
  const saved = read(), inserted = saved.bankReconciliationDrafts[uploaded.draft.id];
  assert.deepEqual(saved.bankReconciliationDrafts[later.id], later, 'later rows and decisions are preserved byte-for-byte');
  assert.deepEqual(inserted.summary, { format: 'CSV', from: '2026-12-09', to: '2026-12-10', openingBalance: 100,
    closingBalance: 150, totalDebits: 10, totalCredits: 60, validated: true });
  assert.deepEqual(inserted.insertedBeforePendingDrafts, [later.id]);
  assert.equal(saved.auditLog.some(entry => entry.action === 'BANK_RECONCILIATION_FINALIZED_GAP_DRAFT_INSERTED'), true);
  const ordered = await invoke('GET', '/api/expenses/bank-statements', { query: { nature, account }, user: reviewer });
  assert.deepEqual(ordered.body.draftOptions.map(item => item.draftId), [inserted.id, later.id]);
});

test('3448 uses the exact preceding unfinished bank close instead of carrying its ledger difference twice', async () => {
  const nature = 'SANKI', account = 'Axis Bank 3448';
  const earlier = { ...draft('BRD-3448-DEC-1-3', nature, account, '2026-12-01', '2026-12-03'),
    transactions: [{ date: '2026-12-03', description: 'Earlier statement movement', reference: '3448-EARLIER',
      debit: 67770.27, credit: 0, balance: 690636.51 }],
    summary: { from: '2026-12-01', to: '2026-12-03', openingBalance: 758406.78,
      closingBalance: 690636.51, totalDebits: 67770.27, totalCredits: 0, validated: true } };
  const later = { ...draft('BRD-3448-DEC-4', nature, account, '2026-12-04', '2026-12-04'),
    summary: { from: '2026-12-04', to: '2026-12-04', openingBalance: 690636.51,
      closingBalance: 690636.51, totalDebits: 0, totalCredits: 0, validated: true } };
  const approval = { id: 'APP-3448-EARLIER', draftId: earlier.id, nature, account, from: '2026-12-01',
    to: '2026-12-03', status: 'pending', requestedBy: reviewer.username, requestedAt: '2026-12-03T12:00:00.000Z' };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [],
    adjustments: [{ id: 'ADJ-3448-LEDGER-TO-DEC-3', nature, account, date: '2026-12-03', amount: -67740.77,
      note: 'Ledger carry is ₹29.50 above the physical statement close' }], reconciliationExpenses: [],
    bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [],
    salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [], bankDateOverrides: {}, bankReconciliationLinks: {},
    bankStatements: { [account]: finalizedBook('2026-11-30', 758406.78) },
    bankReconciliationDrafts: { [earlier.id]: earlier, [later.id]: later },
    bankReconciliationApprovals: { [approval.id]: approval }, openingBalances: { [account]: 0 },
    openingBalancesByNature: { [nature]: { [account]: 0 } }, physicalBankOpeningBalances: { [account]: 0 },
    auditLog: [], auditSeq: 0 });
  write(state);
  const before = clone(read());
  const response = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: later.id }, user: reviewer
  });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const view = response.body.draft;
  assert.equal(view.openingAnchorSource, 'unfinished_statement');
  assert.equal(view.openingAnchorRecordId, earlier.id);
  assert.equal(view.currentOpening, 690636.51);
  assert.equal(view.openingContinuityGap, 0);
  assert.equal(view.balanceDifference, 0);
  assert.equal(view.provisionalStatementAnchor, true);
  assert.equal(view.reconciliationConflicts.some(item => /opening anchor|historical balance/i.test(item.message)), false);
  const after = read();
  assert.deepEqual(after.bankReconciliationDrafts[earlier.id], before.bankReconciliationDrafts[earlier.id]);
  assert.deepEqual(after.bankReconciliationApprovals[approval.id], before.bankReconciliationApprovals[approval.id]);
});

test('8181 same-day statement parts use exact unfinished continuity while the earliest historical conflict remains visible', async () => {
  const nature = 'SANKI', account = 'IndusInd Bank 8181';
  const earlier = { ...draft('BRD-1796640126008-b08464', nature, account, '2026-12-07', '2026-12-07'),
    createdAt: '2026-12-07T12:00:00.000Z', transactions: [
      { date: '2026-12-07', description: 'First statement part payment', reference: '634143225123',
        debit: 240.60, credit: 0, balance: 541.01 }
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-07', to: '2026-12-07',
      openingBalance: 781.61, closingBalance: 541.01, totalDebits: 240.60, totalCredits: 0,
      validated: true } };
  const later = { ...draft('BRD-1796727636657-334eab', nature, account, '2026-12-07', '2026-12-08'),
    createdAt: '2026-12-08T07:53:18.912Z', queuedAfterApprovalDraftIds: [earlier.id], transactions: [
      { date: '2026-12-07', description: 'Second statement part payment', reference: '634147807012',
        debit: 179, credit: 0, balance: 362.01 },
      { date: '2026-12-08', description: 'Latest period receipt', reference: '634258803817',
        debit: 0, credit: 179, balance: 541.01 }
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-07', to: '2026-12-08',
      openingBalance: 541.01, closingBalance: 541.01, totalDebits: 179, totalCredits: 179,
      validated: true } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [
      { id: 'ADJ-8181-FIRST-PART', nature, account, date: '2026-12-07', amount: -240.60,
        bankReference: '634143225123', note: 'First statement part payment' },
      { id: 'ADJ-8181-SECOND-PART', nature, account, date: '2026-12-07', amount: -179,
        bankReference: '634147807012', note: 'Second statement part payment' },
      { id: 'ADJ-8181-LATEST-RECEIPT', nature, account, date: '2026-12-08', amount: 179,
        bankReference: '634258803817', note: 'Latest period receipt' }
    ],
    reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {},
    loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [], bankDateOverrides: {},
    bankReconciliationLinks: {}, bankStatements: { [account]: finalizedBook('2026-11-30', 781.61, { deferred: true }) },
    bankReconciliationDrafts: { [earlier.id]: earlier, [later.id]: later }, bankReconciliationApprovals: {},
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0 });
  write(state);
  const laterResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: later.id }, user: reviewer
  });
  assert.equal(laterResponse.status, 200, JSON.stringify(laterResponse.body));
  assert.equal(laterResponse.body.draft.openingAnchorSource, 'unfinished_statement');
  assert.equal(laterResponse.body.draft.openingAnchorRecordId, earlier.id);
  assert.equal(laterResponse.body.draft.currentOpening, 541.01);
  assert.equal(laterResponse.body.draft.openingContinuityGap, null,
    'the same-day cutoff is already represented by the protected physical closing');
  assert.equal(laterResponse.body.draft.postedPeriodNet, 0,
    'the protected first-part ₹240.60 movement is already included in the ₹541.01 opening');
  assert.equal(laterResponse.body.draft.balanceDifference, 0);
  assert.equal(laterResponse.body.draft.sameDayStatementContinuation, true);
  assert.equal(laterResponse.body.draft.reconciliationConflicts.some(item => /deferred or unreconciled/.test(item.message)), false);

  const earlierResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: earlier.id }, user: reviewer
  });
  assert.equal(earlierResponse.status, 200, JSON.stringify(earlierResponse.body));
  assert.equal(earlierResponse.body.draft.openingAnchorSource, 'unavailable');
  assert.equal(earlierResponse.body.draft.reconciliationConflicts.some(item => /deferred or unreconciled/.test(item.message)), true,
    'the oldest unresolved historical anchor is preserved and must still be fixed there');
});

test('8181 later review follows the complete pending same-day chain while finalization remains oldest-first', async () => {
  const nature = 'SANKI', account = 'IndusInd Bank 8181';
  const first = { ...draft('BRD-1796827776818-1affa5', nature, account, '2026-12-09', '2026-12-09'),
    createdAt: '2026-12-09T08:00:00.000Z', transactions: [
      { date: '2026-12-09', description: 'First part payment', reference: '8181-FIRST-DEBIT',
        debit: 19281, credit: 0, balance: -13783.35 },
      { date: '2026-12-09', description: 'First part receipt', reference: '8181-FIRST-CREDIT',
        debit: 0, credit: 19000, balance: 5216.65 },
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-09',
      openingBalance: 5497.65, closingBalance: 5216.65, totalDebits: 19281, totalCredits: 19000,
      validated: true } };
  const second = { ...draft('BRD-1796830648638-f4f718', nature, account, '2026-12-09', '2026-12-09'),
    createdAt: '2026-12-09T09:00:00.000Z', transactions: [
      { date: '2026-12-09', description: 'Second part receipt', reference: '8181-SECOND-CREDIT',
        debit: 0, credit: 38, balance: 5254.65 },
    ], resolutions: { 'bank-0': { action: 'accept_match', appId: 'ADJ-8181-SECOND-CREDIT',
      reason: 'Exact second statement part', by: reviewer.username, at: '2026-12-09T09:05:00.000Z' } },
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-09',
      openingBalance: 5216.65, closingBalance: 5254.65, totalDebits: 0, totalCredits: 38,
      validated: true } };
  const current = { ...draft('BRD-1797851780657-ef72d7', nature, account, '2026-12-09', '2026-12-18'),
    createdAt: '2026-12-18T09:00:00.000Z', transactions: [
      { date: '2026-12-10', description: 'Later period payment', reference: '8181-LATER-DEBIT',
        debit: 50568.92, credit: 0, balance: -45314.27 },
      { date: '2026-12-18', description: 'Later period receipt', reference: '8181-LATER-CREDIT',
        debit: 0, credit: 45359, balance: 44.73 },
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-18',
      openingBalance: 5254.65, closingBalance: 44.73, totalDebits: 50568.92, totalCredits: 45359,
      validated: true } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [
      { id: 'ADJ-8181-FIRST-DEBIT', nature, account, date: '2026-12-09', amount: -19281,
        bankReference: '8181-FIRST-DEBIT', note: 'First part payment' },
      { id: 'ADJ-8181-FIRST-CREDIT', nature, account, date: '2026-12-09', amount: 19000,
        bankReference: '8181-FIRST-CREDIT', note: 'First part receipt' },
      { id: 'ADJ-8181-SECOND-CREDIT', nature, account, date: '2026-12-09', amount: 38,
        bankReference: '8181-SECOND-CREDIT', note: 'Second part receipt' },
      { id: 'ADJ-8181-LATER-DEBIT', nature, account, date: '2026-12-10', amount: -50568.92,
        bankReference: '8181-LATER-DEBIT', note: 'Later period payment' },
      { id: 'ADJ-8181-LATER-CREDIT', nature, account, date: '2026-12-18', amount: 45359,
        bankReference: '8181-LATER-CREDIT', note: 'Later period receipt' },
    ], reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [],
    receivables: {}, loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [],
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankStatements: { [account]: finalizedBook('2026-12-08', 5497.65) },
    bankReconciliationDrafts: { [first.id]: first, [second.id]: second, [current.id]: current },
    bankReconciliationApprovals: {}, openingBalances: { [account]: 0 },
    openingBalancesByNature: { [nature]: { [account]: 0 } }, physicalBankOpeningBalances: { [account]: 0 },
    auditLog: [], auditSeq: 0 });
  write(state);

  const response = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: current.id }, user: reviewer
  });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const view = response.body.draft;
  assert.equal(view.openingAnchorSource, 'unfinished_statement');
  assert.equal(view.openingAnchorRecordId, second.id);
  assert.equal(view.currentOpening, 5254.65);
  assert.equal(view.balanceDifference, 0, JSON.stringify({ currentOpening: view.currentOpening,
    postedPeriodNet: view.postedPeriodNet, pendingLedgerNet: view.pendingLedgerNet,
    ledgerClosingBalance: view.ledgerClosingBalance, bankClosingBalance: view.bankClosingBalance,
    carryForwardNet: view.carryForwardNet, openingContinuityGap: view.openingContinuityGap,
    conflicts: view.reconciliationConflicts }));
  assert.equal(view.reconciliationConflicts.some(item => item.type === 'unfinished_statement_opening_gap'), false);

  const blocked = await invoke('POST', '/api/expenses/bank-statements/finalize', {
    body: { draftId: current.id }, user: reviewer
  });
  assert.equal(blocked.status, 409, JSON.stringify(blocked.body));
  assert.equal(blocked.body.approvalOrderRequired, true);
  assert.equal(blocked.body.earlierDraftId, first.id);

  const firstRequest = await invoke('POST', '/api/expenses/bank-statements/finalize', {
    body: { draftId: first.id }, user: reviewer
  });
  assert.equal(firstRequest.status, 202, JSON.stringify(firstRequest.body));
  const approveFirst = await invoke('POST', '/api/expenses/bank-statements/finalize', {
    body: { draftId: first.id, approveRequestId: firstRequest.body.approval.id, approveCurrentState: true }, user: owner
  });
  assert.equal(approveFirst.status, 200, JSON.stringify(approveFirst.body));

  const secondViewResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: second.id }, user: reviewer
  });
  assert.equal(secondViewResponse.status, 200, JSON.stringify(secondViewResponse.body));
  const secondView = secondViewResponse.body.draft;
  assert.equal(secondView.openingAnchorSource, 'finalized_import');
  assert.equal(secondView.sameDayStatementContinuation, true);
  assert.equal(secondView.currentOpening, 5216.65);
  assert.equal(secondView.balanceDifference, 0);
  assert.equal(secondView.reconciliationConflicts.some(item => item.type === 'unfinished_statement_opening_gap'), false);

  const secondRequest = await invoke('POST', '/api/expenses/bank-statements/finalize', {
    body: { draftId: second.id }, user: reviewer
  });
  assert.equal(secondRequest.status, 202, JSON.stringify(secondRequest.body));
  const approveSecond = await invoke('POST', '/api/expenses/bank-statements/finalize', {
    body: { draftId: second.id, approveRequestId: secondRequest.body.approval.id, approveCurrentState: true }, user: owner
  });
  assert.equal(approveSecond.status, 200, JSON.stringify(approveSecond.body));

  const currentAfterSecondResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: current.id }, user: reviewer
  });
  assert.equal(currentAfterSecondResponse.status, 200, JSON.stringify(currentAfterSecondResponse.body));
  const currentAfterSecond = currentAfterSecondResponse.body.draft;
  assert.equal(currentAfterSecond.openingAnchorSource, 'last_reconciliation');
  assert.equal(currentAfterSecond.currentOpening, 5254.65);
  assert.equal(currentAfterSecond.balanceDifference, 0);
  assert.equal(currentAfterSecond.reconciliationConflicts.some(item => item.type === 'unfinished_statement_opening_gap'), false);
});

test('8181 earliest same-day cutoff does not claim ledger rows owned by its saved continuation', async () => {
  const nature = 'SANKI', account = 'IndusInd Bank 8181', date = '2026-12-07';
  const earlier = { ...draft('BRD-8181-DEC-7-EARLY-CUTOFF', nature, account, date, date),
    createdAt: date + 'T12:00:00.000Z', transactions: [
      { date, description: 'First statement part payment', reference: '634143225123',
        debit: 240.60, credit: 0, balance: 541.01 }
    ], summary: { format: 'IndusInd mobile PDF', from: date, to: date,
      openingBalance: 781.61, closingBalance: 541.01, totalDebits: 240.60, totalCredits: 0,
      validated: true } };
  const later = { ...draft('BRD-8181-DEC-7-LATER-CUTOFF', nature, account, date, date),
    createdAt: date + 'T18:00:00.000Z', queuedAfterApprovalDraftIds: [earlier.id], transactions: [
      { date, description: 'Second statement part payment', reference: '634147807012',
        debit: 179, credit: 0, balance: 362.01 }
    ], summary: { format: 'IndusInd mobile PDF', from: date, to: date,
      openingBalance: 541.01, closingBalance: 362.01, totalDebits: 179, totalCredits: 0,
      validated: true } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [
      { id: 'ADJ-8181-FIRST-CUTOFF', nature, account, date, amount: -240.60,
        bankReference: '634143225123', note: 'First statement part payment' },
      { id: 'ADJ-8181-LATER-CUTOFF', nature, account, date, amount: -179,
        bankReference: '634147807012', note: 'Second statement part payment' }
    ], reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [],
    receivables: {}, loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [],
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankStatements: {},
    bankReconciliationDrafts: { [earlier.id]: earlier, [later.id]: later }, bankReconciliationApprovals: {},
    openingBalances: { [account]: 781.61 }, openingBalancesByNature: { [nature]: { [account]: 781.61 } },
    physicalBankOpeningBalances: { [account]: 781.61 }, auditLog: [], auditSeq: 0 });
  write(state);

  const earlierResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: earlier.id }, user: reviewer
  });
  assert.equal(earlierResponse.status, 200, JSON.stringify(earlierResponse.body));
  const earlierView = earlierResponse.body.draft;
  assert.equal(earlierView.summary.missing_in_bank || 0, 0,
    'the later cutoff ledger payment belongs to its saved continuation');
  assert.equal(earlierView.postedPeriodNet, -240.60);
  assert.equal(earlierView.ledgerClosing, 541.01);
  assert.equal(earlierView.bankClosing, 541.01);
  assert.equal(earlierView.balanceDifference, 0);
  assert.equal(earlierView.unresolved, 0);

  const laterResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: later.id }, user: reviewer
  });
  assert.equal(laterResponse.status, 200, JSON.stringify(laterResponse.body));
  const laterView = laterResponse.body.draft;
  assert.equal(laterView.postedPeriodNet, -179);
  assert.equal(laterView.ledgerClosing, 362.01);
  assert.equal(laterView.bankClosing, 362.01);
  assert.equal(laterView.balanceDifference, 0);
  assert.equal(laterView.unresolved, 0);
});

test('8181 sibling statement tails sharing a finalized cutoff keep ledger rows in their exact preview', async () => {
  const nature = 'SANKI', account = 'IndusInd Bank 8181', rootId = 'BRD-8181-FINALIZED-ROOT';
  const middle = { ...draft('BRD-8181-DEC-7-8-MIDDLE', nature, account, '2026-12-07', '2026-12-08'),
    createdAt: '2026-12-08T08:00:00.000Z', queuedAfterApprovalDraftIds: [rootId], transactions: [
      { date: '2026-12-08', description: 'Middle cutoff receipt', reference: '8181-MIDDLE-100',
        debit: 0, credit: 100, balance: 641.01 }
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-07', to: '2026-12-08',
      openingBalance: 541.01, closingBalance: 641.01, totalDebits: 0, totalCredits: 100,
      validated: true } };
  const later = { ...draft('BRD-8181-DEC-8-LATER', nature, account, '2026-12-08', '2026-12-08'),
    createdAt: '2026-12-08T18:00:00.000Z', queuedAfterApprovalDraftIds: [rootId], transactions: [
      { date: '2026-12-08', description: 'Aggarwal Supermart Pvt. Ltd.', reference: '8181-LATER-70-A',
        debit: 70, credit: 0, balance: 571.01 },
      { date: '2026-12-08', description: 'Porter', reference: '8181-LATER-70-B',
        debit: 70, credit: 0, balance: 501.01 }
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08',
      openingBalance: 641.01, closingBalance: 501.01, totalDebits: 140, totalCredits: 0,
      validated: true } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [
      { id: 'ADJ-8181-MIDDLE-100', nature, account, date: '2026-12-08', amount: 100,
        bankReference: '8181-MIDDLE-100', note: 'Middle cutoff receipt' },
      { id: 'ADJ-8181-LATER-70-A', nature, account, date: '2026-12-08', amount: -70,
        bankReference: '8181-LATER-70-A', note: 'Aggarwal Supermart Pvt. Ltd.' },
      { id: 'ADJ-8181-LATER-70-B', nature, account, date: '2026-12-08', amount: -70,
        bankReference: '8181-LATER-70-B', note: 'Porter' }
    ], reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [],
    receivables: {}, loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [],
    bankDateOverrides: {}, bankReconciliationLinks: {},
    bankStatements: { [account]: finalizedBook('2026-12-07', 541.01) },
    bankReconciliationDrafts: { [middle.id]: middle, [later.id]: later }, bankReconciliationApprovals: {},
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0 });
  write(state);

  const middleResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: middle.id }, user: reviewer
  });
  assert.equal(middleResponse.status, 200, JSON.stringify(middleResponse.body));
  const middleView = middleResponse.body.draft;
  assert.equal(middleView.summary.missing_in_bank || 0, 0,
    'the two ₹70 payments belong only to the later sibling cutoff');
  assert.equal(middleView.postedPeriodNet, 100);
  assert.equal(middleView.ledgerClosing, 641.01);
  assert.equal(middleView.bankClosing, 641.01);
  assert.equal(middleView.balanceDifference, 0);
  assert.equal(middleView.unresolved, 0);

  const laterResponse = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: later.id }, user: reviewer
  });
  assert.equal(laterResponse.status, 200, JSON.stringify(laterResponse.body));
  const laterView = laterResponse.body.draft;
  assert.equal(laterView.summary.missing_in_bank || 0, 0);
  assert.equal(laterView.postedPeriodNet, -140);
  assert.equal(laterView.ledgerClosing, 501.01);
  assert.equal(laterView.bankClosing, 501.01);
  assert.equal(laterView.balanceDifference, 0);
  assert.equal(laterView.unresolved, 0);
});

test('8181 later same-day-only preview starts from the protected physical close instead of rebuilding ledger history', async () => {
  const nature = 'SANKI', account = 'IndusInd Bank 8181';
  const earlier = { ...draft('BRD-8181-DEC-8-EARLY', nature, account, '2026-12-08', '2026-12-08'),
    createdAt: '2026-12-08T07:00:00.000Z', transactions: [
      { date: '2026-12-08', description: 'Earlier part receipt', reference: '8181-EARLY-18865',
        debit: 0, credit: 188.65, balance: 188.65 }
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08',
      openingBalance: 0, closingBalance: 188.65, totalDebits: 0, totalCredits: 188.65,
      validated: true } };
  const later = { ...draft('BRD-8181-DEC-8-LATE', nature, account, '2026-12-08', '2026-12-08'),
    createdAt: '2026-12-08T18:00:00.000Z', queuedAfterApprovalDraftIds: [earlier.id], transactions: [
      { date: '2026-12-08', description: 'Later transfers and expenses', reference: '8181-LATE-NET-5309',
        debit: 6968, credit: 12277, balance: 5497.65 }
    ], summary: { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08',
      openingBalance: 188.65, closingBalance: 5497.65, totalDebits: 6968, totalCredits: 12277,
      validated: true } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [
      { id: 'ADJ-8181-EARLY-18865', nature, account, date: '2026-12-08', amount: 188.65,
        bankReference: '8181-EARLY-18865', note: 'Protected earlier same-day receipt' },
      { id: 'ADJ-8181-LATE-5309', nature, account, date: '2026-12-08', amount: 5309,
        bankReference: '8181-LATE-NET-5309', note: 'Uncovered later same-day net movement' }
    ], reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [],
    receivables: {}, loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [],
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankStatements: {},
    bankReconciliationDrafts: { [earlier.id]: earlier, [later.id]: later }, bankReconciliationApprovals: {},
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0 });
  write(state);

  const response = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: later.id }, user: reviewer
  });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const view = response.body.draft;
  assert.equal(view.openingAnchorSource, 'unfinished_statement');
  assert.equal(view.openingAnchorRecordId, earlier.id);
  assert.equal(view.sameDayStatementContinuation, true);
  assert.equal(view.currentOpening, 188.65);
  assert.equal(view.postedPeriodNet, 5309);
  assert.equal(view.ledgerClosing, 5497.65);
  assert.equal(view.bankClosing, 5497.65);
  assert.equal(view.balanceDifference, 0);
  assert.equal(view.balanceResolved, true);
});

test('7883 later period carries the exact 30 November bank close including the pending Namita debit', async () => {
  const nature = 'SAMAST', account = 'IndusInd Bank 7883';
  const namita = { ...draft('BRD-1796030834732-1283c7', nature, account, '2026-11-28', '2026-11-29'),
    createdAt: '2026-11-30T09:27:14.732Z', transactions: [
      { date: '2026-11-29', description: 'UPI/320226248146/DR /NAMI/HDFC/1988@ok hdfcbank',
        reference: '320226248146', debit: 10000, credit: 0, balance: 16051.45 }
    ], resolutions: { 'bank-0': { action: 'create_internal_transfer', postingNature: 'PERSONAL',
      otherNature: 'PERSONAL', otherAccount: 'Namita 5464', principalAmount: 10000,
      reason: 'For Household Expenses' } },
    summary: { format: 'IndusInd Privilege savings PDF', from: '2026-11-28', to: '2026-11-29',
      openingBalance: 26051.45, closingBalance: 16051.45, totalDebits: 10000, totalCredits: 0,
      validated: true } };
  const cutoff = { ...draft('BRD-1796134881578-153ddb', nature, account, '2026-11-30', '2026-11-30'),
    createdAt: '2026-12-01T14:34:41.584Z', transactions: [
      { date: '2026-11-30', description: 'Chopra paints', reference: '619202370383',
        debit: 210, credit: 0, balance: 15841.45 },
      { date: '2026-11-30', description: 'Porter', reference: '619203033119',
        debit: 165, credit: 0, balance: 15676.45 }
    ], summary: { format: 'IndusInd Privilege savings PDF', from: '2026-11-30', to: '2026-11-30',
      openingBalance: 16051.45, closingBalance: 15676.45, totalDebits: 375, totalCredits: 0,
      validated: true } };
  const current = { ...draft('BRD-1796716398912-3de3a2', nature, account, '2026-12-02', '2026-12-07'),
    createdAt: '2026-12-08T07:53:18.912Z', transactions: [
      { date: '2026-12-07', description: 'Household transfer to Arshpreet', reference: '7883-CURRENT-4930',
        debit: 4930, credit: 0, balance: 10746.45 }
    ], resolutions: { 'bank-0': { action: 'create_internal_transfer', postingNature: 'PERSONAL',
      otherNature: 'PERSONAL', otherAccount: 'Arshpreet 1234', principalAmount: 4930,
      reason: 'Verified household transfer' } },
    summary: { format: 'IndusInd Privilege savings PDF', from: '2026-12-02', to: '2026-12-07',
      openingBalance: 15676.45, closingBalance: 10746.45, totalDebits: 4930, totalCredits: 0,
      validated: true } };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [],
    reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {},
    loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [], bankDateOverrides: {},
    bankReconciliationLinks: {}, bankStatements: {}, bankReconciliationDrafts: {
      [namita.id]: namita, [cutoff.id]: cutoff, [current.id]: current
    }, bankReconciliationApprovals: {}, openingBalances: {}, openingBalancesByNature: { [nature]: {} },
    physicalBankOpeningBalances: { [account]: 26051.45 }, auditLog: [], auditSeq: 0 });
  write(state);
  const response = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: current.id }, user: reviewer
  });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const view = response.body.draft;
  assert.equal(view.openingAnchorSource, 'unfinished_statement');
  assert.equal(view.openingAnchorRecordId, cutoff.id);
  assert.equal(view.currentOpening, 15676.45);
  assert.equal(view.ledgerClosing, 10746.45);
  assert.equal(view.bankClosing, 10746.45);
  assert.equal(view.balanceDifference, 0);
  assert.deepEqual(view.statementGapBeforeOpening, { after: '2026-11-30', before: '2026-12-02' });
  assert.equal(view.reconciliationConflicts.some(item => /opening anchor|historical balance/i.test(item.message)), false);
});

test('0992 does not invent a remaining entry when an earlier preview differs but the selected period independently balances', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const earlier = { ...draft('BRD-0992-DEC-1-2', nature, account, '2026-12-01', '2026-12-02'),
    summary: { from: '2026-12-01', to: '2026-12-02', openingBalance: 0,
      closingBalance: 100, totalDebits: 0, totalCredits: 100, validated: true } };
  const later = { ...draft('BRD-0992-DEC-3-4', nature, account, '2026-12-03', '2026-12-04'),
    transactions: [{ date: '2026-12-03', description: 'Current verified receipt', reference: '0992-CURRENT',
      debit: 0, credit: 50, balance: 200 }],
    resolutions: { 'bank-0': { action: 'link_existing', appId: 'REC-0992-CURRENT',
      reason: 'Existing receipt is the exact current bank transaction' } },
    summary: { from: '2026-12-03', to: '2026-12-04', openingBalance: 150,
      closingBalance: 200, totalDebits: 0, totalCredits: 50, validated: true } };
  const currentApproval = { id: 'APP-0992-CURRENT', draftId: later.id, nature, account,
    from: '2026-12-03', to: '2026-12-04', status: 'pending', requestedBy: reviewer.username,
    requestedAt: '2026-12-04T15:34:00.000Z' };
  const state = Object.assign(clone(baseline), { expenses: {}, transfers: [], adjustments: [],
    receipts: [{ id: 'REC-0992-OPENING', nature, account, date: '2026-12-02', amount: 150,
      source: 'Earlier recorded receipt' }, { id: 'REC-0992-CURRENT', nature, account, date: '2026-12-03',
      amount: 50, source: 'Current verified receipt', bankReference: '0992-CURRENT' }],
    reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [],
    receivables: {}, loanRepayments: [], salesRefunds: [], paytmSettlements: [], paytmPayoutPostings: [],
    bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {},
    bankReconciliationDrafts: { [earlier.id]: earlier, [later.id]: later },
    bankReconciliationApprovals: { [currentApproval.id]: currentApproval }, openingBalances: { [account]: 0 },
    openingBalancesByNature: { [nature]: { [account]: 0 } }, physicalBankOpeningBalances: { [account]: 0 },
    auditLog: [], auditSeq: 0 });
  write(state);
  const response = await invoke('GET', '/api/expenses/bank-statements', {
    query: { nature, account, draftId: later.id }, user: reviewer
  });
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const view = response.body.draft;
  assert.equal(view.workflowStatus, 'waiting_approval');
  assert.equal(view.openingAnchorSource, 'unavailable');
  assert.equal(view.currentOpening, 150);
  assert.equal(view.openingContinuityGap, 0);
  assert.equal(view.balanceDifference, 0);
  assert.equal(view.transactionUnresolved, 0);
  assert.equal(view.reconciliationConflictCount, 0);
  assert.equal(view.unresolved, 0);
  assert.equal(view.reconciliationConflicts.some(item => item.type === 'pending_cutoff_balance_conflict'), false);
});

test('a later personal-bank statement is saved separately while the reviewed period and approval stay unchanged', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const earlier = draft('BRD-PERSONAL-UPLOAD-EARLIER', nature, account, '2098-02-01', '2098-02-01');
  earlier.transactions = [{ date: '2098-02-01', description: 'Reviewed receipt', reference: 'OLD-001', debit: 0, credit: 50, balance: 50 }];
  earlier.summary = { from: '2098-02-01', to: '2098-02-01', openingBalance: 0, closingBalance: 50, totalDebits: 0, totalCredits: 50, validated: true };
  earlier.resolutions = { 'bank-0': { action: 'exclude', reason: 'Reviewed before the next statement', remark: 'Reviewed before the next statement', by: reviewer.username, at: '2098-02-01T11:00:00.000Z' } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [],
    bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { 'BRA-PERSONAL-UPLOAD': { id: 'BRA-PERSONAL-UPLOAD', draftId: earlier.id,
      nature, account, from: '2098-02-01', to: '2098-02-01', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-02-01T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-next-day.csv');
  fs.writeFileSync(csv, 'Date,Narration,Reference,Debit,Credit,Balance\n2098-02-02,Next day receipt,NEXT-001,,100,150\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-next-day.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.separateFromPendingApproval, true);
  assert.equal(uploaded.merged, false);
  const saved = read(), ids = Object.keys(saved.bankReconciliationDrafts);
  assert.deepEqual(ids.sort(), [earlier.id, uploaded.draft.id].sort());
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier, 'the reviewed period remains byte-for-byte unchanged');
  const continuation = saved.bankReconciliationDrafts[uploaded.draft.id];
  assert.equal(continuation.summary.from, '2098-02-02');
  assert.equal(continuation.summary.to, '2098-02-02');
  assert.equal(continuation.summary.openingBalance, 50);
  assert.equal(continuation.summary.closingBalance, 150);
  assert.deepEqual(continuation.transactions.map(row => row.reference), ['NEXT-001']);
  assert.deepEqual(continuation.queuedAfterApprovalDraftIds, [earlier.id]);
  assert.equal(saved.bankReconciliationApprovals['BRA-PERSONAL-UPLOAD'].status, 'pending');
  assert.deepEqual(saved.bankStatements, {}, 'uploading the next period does not post accounting');
});

test('a previously combined 7883-style record is restored into separate protected periods', () => {
  const nature = 'SAMAST', account = 'IndusInd Bank 7883';
  const earlier = { ...draft('BRD-7883-EARLIER', nature, account, '2098-11-28', '2098-11-29'),
    transactions: [{ date: '2098-11-29', description: 'Reviewed household transfer', reference: 'OLD-10000', debit: 10000, credit: 0, balance: 16051.45 }],
    resolutions: { 'bank-0': { action: 'create_internal_transfer', reason: 'For household expenses', otherAccount: 'ICICI Bank 0993', by: reviewer.username, at: '2098-11-30T09:00:00.000Z' } },
    summary: { from: '2098-11-28', to: '2098-11-29', openingBalance: 26051.45, closingBalance: 16051.45, totalDebits: 10000, totalCredits: 0, validated: true } };
  const later = { ...draft('BRD-7883-LATER', nature, account, '2098-11-30', '2098-11-30'),
    transactions: [
      { date: '2098-11-30', description: 'Chopra paints', reference: 'NEW-210', debit: 210, credit: 0, balance: 15841.45 },
      { date: '2098-11-30', description: 'Porter', reference: 'NEW-165', debit: 165, credit: 0, balance: 15676.45 }
    ], summary: { from: '2098-11-30', to: '2098-11-30', openingBalance: 16051.45, closingBalance: 15676.45, totalDebits: 375, totalCredits: 0, validated: true } };
  const combined = clone(earlier);combined.transactions=earlier.transactions.concat(later.transactions);combined.summary={from:'2098-11-28',to:'2098-11-30',openingBalance:26051.45,closingBalance:15676.45,totalDebits:10375,totalCredits:0,validated:true};combined.sourceStatements=[{originalName:'earlier.csv',from:'2098-11-28',to:'2098-11-29'},{originalName:'later.csv',from:'2098-11-30',to:'2098-11-30'}];combined.continuationMerge={at:'2098-11-30T12:00:00.000Z',by:'system',sourceDraftIds:[later.id],before:{from:'2098-11-28',to:'2098-11-29',rows:1,closingBalance:16051.45},after:{from:'2098-11-28',to:'2098-11-30',rows:3,closingBalance:15676.45},cumulativeStatementTrims:[]};
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: combined }, bankReconciliationApprovals: { APPROVAL: { id: 'APPROVAL', draftId: earlier.id, nature, account, from: '2098-11-28', to: '2098-11-29', status: 'superseded', requestedBy: reviewer.username, requestedAt: '2098-11-30T10:00:00.000Z', supersededReason:'The same reconciliation was extended with a later verified statement period.' } }, auditLog: [], auditSeq: 0 });
  const restored = restoreCombinedPendingReconciliationPeriods(state, 'system');
  assert.equal(restored.length, 1);
  assert.deepEqual(Object.keys(state.bankReconciliationDrafts).sort(), [earlier.id, later.id].sort());
  assert.deepEqual(state.bankReconciliationDrafts[earlier.id].transactions.map(row => row.reference), ['OLD-10000']);
  assert.deepEqual(state.bankReconciliationDrafts[earlier.id].resolutions['bank-0'], earlier.resolutions['bank-0']);
  assert.deepEqual(state.bankReconciliationDrafts[later.id].transactions.map(row => row.reference), ['NEW-210', 'NEW-165']);
  assert.deepEqual(state.bankReconciliationDrafts[later.id].summary, { from: '2098-11-30', to: '2098-11-30', openingBalance: 16051.45, closingBalance: 15676.45, totalDebits: 375, totalCredits: 0, validated: true });
  assert.equal(state.bankReconciliationApprovals.APPROVAL.status, 'pending');
  assert.ok(state.auditLog.some(event => event.action === 'BANK_RECONCILIATION_PERIODS_RESTORED'));
  assert.equal(restoreCombinedPendingReconciliationPeriods(state, 'system').length, 0, 'the repair is idempotent');
});

test('a legacy 7883 combined record is restored from its immutable approval cutoff', () => {
  const nature = 'SAMAST', account = 'IndusInd Bank 7883', draftId = 'BRD-7883-LEGACY';
  const combined = { ...draft(draftId, nature, account, '2098-11-28', '2098-11-30'),
    transactions: [
      { date: '2098-11-29', description: 'Reviewed household transfer', reference: 'OLD-10000', debit: 10000, credit: 0, balance: 16051.45 },
      { date: '2098-11-30', description: 'Chopra paints', reference: 'NEW-210', debit: 210, credit: 0, balance: 15841.45 },
      { date: '2098-11-30', description: 'Porter', reference: 'NEW-165', debit: 165, credit: 0, balance: 15676.45 }
    ],
    resolutions: { 'bank-0': { action: 'create_internal_transfer', reason: 'For household expenses', otherAccount: 'ICICI Bank 0993', by: reviewer.username, at: '2098-11-30T09:00:00.000Z' } },
    summary: { from: '2098-11-28', to: '2098-11-30', openingBalance: 26051.45, closingBalance: 15676.45, totalDebits: 10375, totalCredits: 0, validated: true },
    sourceStatements: [{ originalName: 'combined.csv', from: '2098-11-28', to: '2098-11-30' }]
  };
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [draftId]: combined }, bankReconciliationApprovals: { APPROVAL: { id: 'APPROVAL', draftId, nature, account, from: '2098-11-28', to: '2098-11-29', status: 'pending', requestedBy: reviewer.username, requestedAt: '2098-11-30T10:00:00.000Z' } }, auditLog: [], auditSeq: 0 });
  const restored = restoreCombinedPendingReconciliationPeriods(state, 'system');
  assert.equal(restored.length, 1);
  const continuationId = draftId + '-CONT-20981129';
  assert.deepEqual(state.bankReconciliationDrafts[draftId].transactions.map(row => row.reference), ['OLD-10000']);
  assert.deepEqual(state.bankReconciliationDrafts[draftId].summary, { from: '2098-11-28', to: '2098-11-29', openingBalance: 26051.45, closingBalance: 16051.45, totalDebits: 10000, totalCredits: 0, validated: true });
  assert.deepEqual(state.bankReconciliationDrafts[draftId].resolutions['bank-0'], combined.resolutions['bank-0']);
  assert.deepEqual(state.bankReconciliationDrafts[continuationId].transactions.map(row => row.reference), ['NEW-210', 'NEW-165']);
  assert.deepEqual(state.bankReconciliationDrafts[continuationId].summary, { from: '2098-11-30', to: '2098-11-30', openingBalance: 16051.45, closingBalance: 15676.45, totalDebits: 375, totalCredits: 0, validated: true });
  assert.equal(state.bankReconciliationApprovals.APPROVAL.status, 'pending');
  assert.equal(restoreCombinedPendingReconciliationPeriods(state, 'system').length, 0, 'the approval-boundary repair is idempotent');
});

test('the 29 November 7883 Namita debit links the existing transfer once without changing bank evidence', async () => {
  const nature='SAMAST',account='IndusInd Bank 7883',draftId='BRD-7883-NAMITA-20261129',transferId='TR-NAMITA-10000';
  const bank={date:'2026-11-29',description:'UPI/DR/NAMITA/HDFC/1988',reference:'632012345678',debit:10000,credit:0,balance:16051.45};
  const current={...draft(draftId,nature,account,'2026-11-28','2026-11-29'),transactions:[bank],resolutions:{'bank-0':{action:'create_internal_transfer',reason:'Namita household funds',otherNature:'PERSONAL',otherAccount:'Namita 5464',classification:'owner_withdrawal',postingNature:'PERSONAL',by:reviewer.username,at:'2026-11-29T10:00:00.000Z'}},transactionOwnership:{'bank-0':{nature:'PERSONAL',reason:'Household transfer',by:reviewer.username,at:'2026-11-29T10:00:00.000Z',source:'manual'}},summary:{from:'2026-11-28',to:'2026-11-29',openingBalance:26051.45,closingBalance:16051.45,totalDebits:10000,totalCredits:0,validated:true}};
  const transfer={id:transferId,nature:'PERSONAL',fromNature:'PERSONAL',toNature:'PERSONAL',classification:'internal_transfer',fromAccount:account,toAccount:'Namita 5464',amount:10000,date:'2026-11-29',proof:'proof.jpg',note:'Namita household transfer',createdBy:'owner-user',createdAt:'2026-11-29T09:00:00.000Z'};
  const state=Object.assign(clone(baseline),{expenses:{},receipts:[],transfers:[transfer],adjustments:[],reconciliationExpenses:[],bankTruthMovements:[],vendorAdvances:[],vendorOpeningPayables:[],receivables:{},loanRepayments:[],salesRefunds:[],paytmSettlements:[],paytmPayoutPostings:[],bankStatements:{},bankDateOverrides:{},bankReconciliationLinks:{},bankReconciliationApprovals:{},bankReconciliationDrafts:{[draftId]:current},openingBalances:{},openingBalancesByNature:{SAMAST:{[account]:26051.45},PERSONAL:{}},physicalBankOpeningBalances:{[account]:26051.45},oneTimeMigrations:{},auditLog:[],auditSeq:0});
  const originalTransfer=clone(transfer),originalBank=clone(bank);
  assert.equal(applyIndus7883Nov29NamitaTransferReconciliationRepair(state),true);
  assert.equal(state.transfers.length,1);
  assert.deepEqual(Object.fromEntries(['id','fromAccount','toAccount','amount','date','proof'].map(key=>[key,state.transfers[0][key]])),Object.fromEntries(['id','fromAccount','toAccount','amount','date','proof'].map(key=>[key,originalTransfer[key]])));
  assert.deepEqual(state.bankReconciliationDrafts[draftId].transactions[0],originalBank);
  assert.equal(state.bankReconciliationDrafts[draftId].resolutions['bank-0'].action,'link_existing');
  assert.equal(state.bankReconciliationDrafts[draftId].resolutions['bank-0'].appId,transferId);
  assert.equal(state.transfers[0].bankReconciliationEvidence.draftId,draftId);
  assert.equal(state.transfers[0].bankReconciliationEvidence.rowId,'bank-0');
  assert.equal(applyIndus7883Nov29NamitaTransferReconciliationRepair(state),false,'the repair is idempotent');
  write(state);
  const view=await invoke('GET','/api/expenses/bank-statements',{query:{nature,account,draftId},user:owner});
  assert.equal(view.status,200,JSON.stringify(view.body));
  assert.equal(view.body.draft.ledgerClosing,16051.45);
  assert.equal(view.body.draft.bankClosing,16051.45);
  assert.equal(view.body.draft.balanceDifference,0);
  assert.equal(view.body.draft.pendingPostingNet,0);
  assert.equal(view.body.draft.unresolved,0);
});

test('a cumulative 0992 statement verifies the repeated history and keeps only the uncovered next-day rows', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const repeatedRows = [
    { date: '2098-08-30', description: 'Opening receipt', reference: 'OLD-001', debit: 0, credit: 100, balance: 100 },
    { date: '2098-11-30', description: 'Prior payment', reference: 'OLD-002', debit: 20, credit: 0, balance: 80 }
  ];
  const earlier = { ...draft('BRD-PERSONAL-CUMULATIVE-EARLIER', nature, account, '2098-08-30', '2098-11-30'),
    transactions: clone(repeatedRows), summary: { from: '2098-08-30', to: '2098-11-30', openingBalance: 0,
      closingBalance: 80, totalDebits: 20, totalCredits: 100, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [],
    bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { 'BRA-PERSONAL-CUMULATIVE': { id: 'BRA-PERSONAL-CUMULATIVE', draftId: earlier.id,
      nature, account, from: '2098-08-30', to: '2098-11-30', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-11-30T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-cumulative.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-08-30,Opening receipt,OLD-001,,100,100',
    '2098-11-30,Prior payment,OLD-002,20,,80',
    '2098-12-01,New receipt,NEW-001,,50,130'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-cumulative.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.separateFromPendingApproval, true);
  assert.equal(uploaded.merged, false);
  assert.equal(uploaded.cumulativeStatementTrim.verifiedRepeatedRows, 2);
  assert.equal(uploaded.cumulativeStatementTrim.retainedRows, 1);
  const saved = read(), continuation = saved.bankReconciliationDrafts[uploaded.draft.id];
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier);
  assert.deepEqual(continuation.transactions.map(row => row.date), ['2098-12-01']);
  assert.deepEqual(continuation.summary, { from: '2098-12-01', to: '2098-12-01', openingBalance: 80,
    closingBalance: 130, totalDebits: 0, totalCredits: 50, validated: true, format: 'CSV' });
  assert.equal(saved.bankReconciliationApprovals['BRA-PERSONAL-CUMULATIVE'].status, 'pending');
  assert.deepEqual(saved.bankStatements, {}, 'verified trimming still posts no accounting');
});

test('a cumulative statement accepts bank narration and reference reformatting when every financial fact and running balance agrees', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const earlier = { ...draft('BRD-PERSONAL-CUMULATIVE-REFORMATTED', nature, account, '2098-08-30', '2098-11-30'),
    transactions: [{ date: '2098-08-30', description: 'Opening receipt', reference: 'OLD-001', debit: 0, credit: 100, balance: 100 }],
    summary: { from: '2098-08-30', to: '2098-11-30', openingBalance: 0, closingBalance: 100,
      totalDebits: 0, totalCredits: 100, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {},
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { REFORMATTED: { id: 'REFORMATTED', draftId: earlier.id, nature, account,
      from: '2098-08-30', to: '2098-11-30', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-11-30T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-reformatted-history.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-08-30,Refreshed cumulative statement wording,REFRESHED-REFERENCE,,100,100',
    '2098-12-01,New receipt,NEW-001,,50,150'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-reformatted-history.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'financials_and_running_balance');
  const saved = read(), continuation = saved.bankReconciliationDrafts[uploaded.draft.id];
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier, 'the retained earlier evidence is not replaced by reformatted narration');
  assert.deepEqual(continuation.transactions.map(row => row.date), ['2098-12-01']);
  assert.equal(continuation.summary.openingBalance, 100);
  assert.equal(continuation.summary.closingBalance, 150);
  assert.equal(saved.bankReconciliationApprovals.REFORMATTED.status, 'pending');
});

test('a cumulative statement may use a different historical window when its protected cutoff closing and next opening agree', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const repeatedRows = [
    { date: '2098-08-30', description: 'Older receipt', reference: 'OLD-001', debit: 0, credit: 100, balance: 100 },
    { date: '2098-11-30', description: 'Older payment', reference: 'OLD-002', debit: 20, credit: 0, balance: 80 }
  ];
  const earlier = { ...draft('BRD-PERSONAL-CUMULATIVE-CUTOFF', nature, account, '2098-08-30', '2098-11-30'),
    transactions: clone(repeatedRows), summary: { from: '2098-08-30', to: '2098-11-30', openingBalance: 0,
      closingBalance: 80, totalDebits: 20, totalCredits: 100, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {},
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { CUTOFF: { id: 'CUTOFF', draftId: earlier.id, nature, account,
      from: '2098-08-30', to: '2098-11-30', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-11-30T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-shifted-window.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-11-30,Visible closing-window receipt,WINDOW-001,,80,80',
    '2098-12-01,New receipt,NEW-001,,50,130'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-shifted-window.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'cutoff_closing_continuity');
  const saved = read(), continuation = saved.bankReconciliationDrafts[uploaded.draft.id];
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier);
  assert.deepEqual(continuation.transactions.map(row => row.date), ['2098-12-01']);
  assert.equal(continuation.summary.openingBalance, 80);
  assert.equal(continuation.summary.closingBalance, 130);
  assert.equal(saved.bankReconciliationApprovals.CUTOFF.status, 'pending');
});

test('a revised cutoff balance saves the uncovered period for review without altering the pending approval', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const earlier = { ...draft('BRD-PERSONAL-CUMULATIVE-PROTECTED', nature, account, '2098-08-30', '2098-11-30'),
    transactions: [{ date: '2098-08-30', description: 'Opening receipt', reference: 'OLD-001', debit: 0, credit: 23923.73, balance: 23923.73 }],
    summary: { from: '2098-08-30', to: '2098-11-30', openingBalance: 0, closingBalance: 23923.73,
      totalDebits: 0, totalCredits: 23923.73, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {},
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { PROTECTED: { id: 'PROTECTED', draftId: earlier.id, nature, account,
      from: '2098-08-30', to: '2098-11-30', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-11-30T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-changed-history.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-08-30,Opening receipt,OLD-001,,23673.73,23673.73',
    '2098-12-01,New receipt,NEW-001,,50,23723.73'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-changed-history.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'cutoff_balance_conflict');
  assert.equal(uploaded.pendingCutoffConflict.waitingClosing, 23923.73);
  assert.equal(uploaded.pendingCutoffConflict.uploadedCutoffClosing, 23673.73);
  assert.equal(uploaded.pendingCutoffConflict.newPeriodOpening, 23673.73);
  assert.equal(uploaded.pendingCutoffConflict.difference, -250);
  assert.equal(uploaded.reconciliationConflicts.some(conflict=>conflict.type==='pending_cutoff_balance_conflict'), true);
  assert.equal(uploaded.canFinalizeTransactions, false);
  const saved = read();
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier);
  assert.deepEqual(saved.bankReconciliationDrafts[uploaded.draft.id].transactions.map(row=>row.date), ['2098-12-01']);
  assert.deepEqual(saved.bankReconciliationApprovals.PROTECTED, store.bankReconciliationApprovals.PROTECTED);
  assert.deepEqual(saved.bankStatements, {});
});

test('8181 keeps the next period reviewable when the bank revises both the cutoff close and next-day opening', () => {
  const earlier = { ...draft('BRD-8181-DEC-7', 'SANKI', 'IndusInd Bank 8181', '2026-12-07', '2026-12-07'),
    transactions: [
      { date: '2026-12-07', description: 'Earlier receipt', reference: '8181-RECEIPT', debit: 0, credit: 1000, balance: 1781.61 },
      { date: '2026-12-07', description: 'Earlier payment', reference: '8181-PAYMENT', debit: 1240.60, credit: 0, balance: 541.01 }
    ],
    summary: { from: '2026-12-07', to: '2026-12-07', openingBalance: 781.61,
      closingBalance: 541.01, totalDebits: 1240.60, totalCredits: 1000, validated: true } };
  const before = clone(earlier), uploaded = { ...draft('BRD-8181-DEC-8', 'SANKI', 'IndusInd Bank 8181', '2026-12-07', '2026-12-08'),
    transactions: [
      ...clone(earlier.transactions),
      { date: '2026-12-07', description: 'Late cutoff credit', reference: '8181-LATE-17060', debit: 0, credit: 170.60, balance: 711.61 },
      { date: '2026-12-08', description: 'New-day receipt', reference: '8181-NEW-1000', debit: 0, credit: 1000, balance: 1751.65 },
      { date: '2026-12-08', description: 'New-day payment', reference: '8181-NEW-300', debit: 300, credit: 0, balance: 1451.65 }
    ],
    summary: { from: '2026-12-07', to: '2026-12-08', openingBalance: 781.61,
      closingBalance: 1451.65, totalDebits: 1540.60, totalCredits: 2170.60, validated: true } };

  const result = trimCumulativeDraftAfterPendingApproval(uploaded, [earlier]);
  assert.equal(result.success, true, JSON.stringify(result));
  assert.equal(result.repeatedMatchBasis, 'cutoff_balance_conflict');
  assert.deepEqual(uploaded.transactions.map(row => row.reference), ['8181-NEW-1000', '8181-NEW-300']);
  assert.deepEqual(uploaded.summary, { from: '2026-12-08', to: '2026-12-08', openingBalance: 751.65,
    closingBalance: 1451.65, totalDebits: 300, totalCredits: 1000, validated: true });
  assert.deepEqual(uploaded.pendingCutoffConflict, { cutoff: '2026-12-07', waitingClosing: 541.01,
    uploadedCutoffClosing: 711.61, newPeriodOpening: 751.65, uploadedCutoffDifference: 170.60,
    statementBoundaryDifference: 40.04, difference: 210.64, waitingForDraftIds: [earlier.id] });
  assert.deepEqual(earlier, before, 'the reviewed 7 December period must remain byte-for-byte unchanged');
});

test('8181 preserves same-day IndusInd running-balance order when a cumulative PDF is newest first', () => {
  const earlier = { ...draft('BRD-8181-THROUGH-DEC-7', 'SANKI', 'IndusInd Bank 8181', '2026-12-07', '2026-12-07'),
    transactions: [
      { date: '2026-12-07', description: 'Protected receipt', reference: '8181-OLD-54101', debit: 0, credit: 541.01, balance: 541.01 }
    ],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-07', to: '2026-12-07', openingBalance: 0,
      closingBalance: 541.01, totalDebits: 0, totalCredits: 541.01, validated: true } };
  const before = clone(earlier);
  // IndusInd prints newest first. All three uncovered rows share a date and do
  // not have timestamps, so date-only sorting would retain the wrong order.
  const uploaded = { ...draft('BRD-8181-THROUGH-DEC-8', 'SANKI', 'IndusInd Bank 8181', '2026-12-07', '2026-12-08'),
    transactions: [
      { date: '2026-12-08', description: 'Latest receipt', reference: '8181-NEW-400', debit: 0, credit: 400, balance: 1741.01 },
      { date: '2026-12-08', description: 'Middle payment', reference: '8181-NEW-200', debit: 200, credit: 0, balance: 1341.01 },
      { date: '2026-12-08', description: 'First receipt', reference: '8181-NEW-1000', debit: 0, credit: 1000, balance: 1541.01 },
      { date: '2026-12-07', description: 'Protected receipt', reference: '8181-OLD-54101', debit: 0, credit: 541.01, balance: 541.01 }
    ],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-07', to: '2026-12-08', openingBalance: 0,
      closingBalance: 1741.01, totalDebits: 200, totalCredits: 1941.01, validated: true } };

  const result = trimCumulativeDraftAfterPendingApproval(uploaded, [earlier]);
  assert.equal(result.success, true, JSON.stringify(result));
  assert.equal(result.repeatedMatchBasis, 'exact');
  assert.deepEqual(uploaded.transactions.map(row => row.reference), ['8181-NEW-1000', '8181-NEW-200', '8181-NEW-400']);
  assert.deepEqual(uploaded.summary, { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08',
    openingBalance: 541.01, closingBalance: 1741.01, totalDebits: 200, totalCredits: 1400, validated: true });
  assert.deepEqual(earlier, before, 'the protected reconciliation must remain byte-for-byte unchanged');
});

test('8181 accepts exact later transactions on the same cutoff date without reopening protected rows', () => {
  const earlier = { ...draft('BRD-8181-EARLY-DEC-8', 'SANKI', 'IndusInd Bank 8181', '2026-12-08', '2026-12-08'),
    // Saved IndusInd source rows remain newest first.
    transactions: [
      { date: '2026-12-08', description: 'Earlier payment', reference: '8181-OLD-100', debit: 100, credit: 0, balance: 200 },
      { date: '2026-12-08', description: 'Earlier receipt', reference: '8181-OLD-200', debit: 0, credit: 200, balance: 300 }
    ],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08', openingBalance: 100,
      closingBalance: 200, totalDebits: 100, totalCredits: 200, validated: true } };
  const before = clone(earlier), uploaded = { ...draft('BRD-8181-LATER-DEC-8', 'SANKI', 'IndusInd Bank 8181', '2026-12-08', '2026-12-08'),
    // The regenerated cumulative PDF is newest first and adds one genuinely
    // later movement while keeping every protected row unchanged.
    transactions: [
      { date: '2026-12-08', description: 'Later receipt', reference: '8181-LATE-50', debit: 0, credit: 50, balance: 250 },
      { date: '2026-12-08', description: 'Earlier payment', reference: '8181-OLD-100', debit: 100, credit: 0, balance: 200 },
      { date: '2026-12-08', description: 'Earlier receipt', reference: '8181-OLD-200', debit: 0, credit: 200, balance: 300 }
    ],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08', openingBalance: 100,
      closingBalance: 250, totalDebits: 100, totalCredits: 250, validated: true } };

  const result = trimCumulativeDraftAfterPendingApproval(uploaded, [earlier]);
  assert.equal(result.success, true, JSON.stringify(result));
  assert.equal(result.repeatedMatchBasis, 'same_day_cutoff_extension');
  assert.equal(result.verifiedRepeatedRows, 2);
  assert.equal(result.lateCutoffRows, 1);
  assert.deepEqual(uploaded.transactions.map(row => row.reference), ['8181-LATE-50']);
  assert.deepEqual(uploaded.summary, { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08',
    openingBalance: 200, closingBalance: 250, totalDebits: 0, totalCredits: 50, validated: true });
  assert.deepEqual(earlier, before, 'the protected 8 December rows must remain byte-for-byte unchanged');
});

test('8181 uses the last closing of an exact same-day saved chain when a cumulative statement reveals a missing bank row', () => {
  const first = { ...draft('BRD-8181-DEC9-FIRST', 'SANKI', 'IndusInd Bank 8181', '2026-12-09', '2026-12-09'),
    createdAt: '2026-12-09T10:00:00.000Z',
    transactions: [{ date: '2026-12-09', description: 'First saved payment', reference: '8181-OLD-100', debit: 100, credit: 0, balance: 900 }],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-09', openingBalance: 1000,
      closingBalance: 900, totalDebits: 100, totalCredits: 0, validated: true } };
  const second = { ...draft('BRD-8181-DEC9-SECOND', 'SANKI', 'IndusInd Bank 8181', '2026-12-09', '2026-12-09'),
    createdAt: '2026-12-09T11:00:00.000Z',
    transactions: [{ date: '2026-12-09', description: 'Second saved receipt', reference: '8181-OLD-38', debit: 0, credit: 38, balance: 938 }],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-09', openingBalance: 900,
      closingBalance: 938, totalDebits: 0, totalCredits: 38, validated: true } };
  const beforeFirst = clone(first), beforeSecond = clone(second), uploaded = { ...draft('BRD-8181-DEC10-CUMULATIVE', 'SANKI', 'IndusInd Bank 8181', '2026-12-09', '2026-12-10'),
    // The IndusInd PDF is newest first. The ₹250 row was not present in either
    // saved 9 December part but is now exact physical bank evidence.
    transactions: [
      { date: '2026-12-10', description: 'Next day payment', reference: '8181-NEXT-50', debit: 50, credit: 0, balance: 1138 },
      { date: '2026-12-09', description: 'Recovered receipt', reference: '8181-MISSING-250', debit: 0, credit: 250, balance: 1188 },
      { date: '2026-12-09', description: 'Second saved receipt', reference: '8181-OLD-38', debit: 0, credit: 38, balance: 938 },
      { date: '2026-12-09', description: 'First saved payment', reference: '8181-OLD-100', debit: 100, credit: 0, balance: 900 }
    ],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-10', openingBalance: 1000,
      closingBalance: 1138, totalDebits: 150, totalCredits: 288, validated: true } };

  const result = trimCumulativeDraftAfterPendingApproval(uploaded, [first, second]);
  assert.equal(result.success, true, JSON.stringify(result));
  assert.equal(result.repeatedMatchBasis, 'late_cutoff_bank_rows');
  assert.equal(result.lateCutoffRows, 1);
  assert.deepEqual(uploaded.transactions.map(row => row.reference), ['8181-MISSING-250', '8181-NEXT-50']);
  assert.deepEqual(uploaded.summary, { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-10',
    openingBalance: 938, closingBalance: 1138, totalDebits: 50, totalCredits: 250, validated: true });
  assert.deepEqual(first, beforeFirst);
  assert.deepEqual(second, beforeSecond);
});

test('8181 rejects an unchanged same-day cumulative re-upload instead of counting rows twice', () => {
  const earlier = { ...draft('BRD-8181-SAME-DAY-DUPLICATE', 'SANKI', 'IndusInd Bank 8181', '2026-12-08', '2026-12-08'),
    transactions: [{ date: '2026-12-08', description: 'Existing receipt', reference: '8181-SAME-100', debit: 0, credit: 100, balance: 100 }],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-08', to: '2026-12-08', openingBalance: 0,
      closingBalance: 100, totalDebits: 0, totalCredits: 100, validated: true } };
  const uploaded = clone(earlier);uploaded.id='BRD-8181-SAME-DAY-DUPLICATE-UPLOAD';
  const result = trimCumulativeDraftAfterPendingApproval(uploaded, [earlier]);
  assert.equal(result.success, false);
  assert.match(result.error, /no additional bank transaction/i);
  assert.deepEqual(uploaded.transactions, earlier.transactions);
});

test('8181 records a statement period through the next no-movement day without reopening protected rows', () => {
  const earlier = { ...draft('BRD-8181-THROUGH-DEC-9', 'SANKI', 'IndusInd Bank 8181', '2026-12-09', '2026-12-09'),
    transactions: [{ date: '2026-12-09', description: 'Protected receipt', reference: '8181-DEC9-38', debit: 0, credit: 38, balance: 5254.65 }],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-09', openingBalance: 5216.65,
      closingBalance: 5254.65, totalDebits: 0, totalCredits: 38, validated: true } };
  const before = clone(earlier), uploaded = { ...draft('BRD-8181-THROUGH-DEC-10', 'SANKI', 'IndusInd Bank 8181', '2026-12-01', '2026-12-10'),
    transactions: clone(earlier.transactions), summary: { format: 'IndusInd mobile PDF', from: '2026-12-01', to: '2026-12-10',
      openingBalance: 5216.65, closingBalance: 5254.65, totalDebits: 0, totalCredits: 38, validated: true } };

  const result = trimCumulativeDraftAfterPendingApproval(uploaded, [earlier]);
  assert.equal(result.success, true, JSON.stringify(result));
  assert.equal(result.repeatedMatchBasis, 'zero_activity_coverage');
  assert.equal(result.zeroActivityCoverage, true);
  assert.deepEqual(uploaded.transactions, []);
  assert.deepEqual(uploaded.summary, { format: 'IndusInd mobile PDF', from: '2026-12-10', to: '2026-12-10',
    openingBalance: 5254.65, closingBalance: 5254.65, totalDebits: 0, totalCredits: 0, validated: true });
  assert.equal(uploaded.pendingCutoffConflict, undefined);
  assert.deepEqual(earlier, before, 'the reviewed 9 December period must remain byte-for-byte unchanged');
});

test('8181 preserves a revised cutoff as an explicit conflict while recording the next no-movement day', () => {
  const earlier = { ...draft('BRD-8181-DEC9-PROTECTED', 'SANKI', 'IndusInd Bank 8181', '2026-12-09', '2026-12-09'),
    transactions: [{ date: '2026-12-09', description: 'Protected receipt', reference: '8181-DEC9-38', debit: 0, credit: 38, balance: 5254.65 }],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-09', to: '2026-12-09', openingBalance: 5216.65,
      closingBalance: 5254.65, totalDebits: 0, totalCredits: 38, validated: true } };
  const before = clone(earlier), uploaded = { ...draft('BRD-8181-DEC10-REVISED', 'SANKI', 'IndusInd Bank 8181', '2026-12-01', '2026-12-10'),
    transactions: [{ date: '2026-12-09', description: 'Revised receipt history', reference: '8181-DEC9-38', debit: 0, credit: 38, balance: 5004.65 }],
    summary: { format: 'IndusInd mobile PDF', from: '2026-12-01', to: '2026-12-10', openingBalance: 4966.65,
      closingBalance: 5004.65, totalDebits: 0, totalCredits: 38, validated: true } };

  const result = trimCumulativeDraftAfterPendingApproval(uploaded, [earlier]);
  assert.equal(result.success, true, JSON.stringify(result));
  assert.equal(result.repeatedMatchBasis, 'zero_activity_cutoff_conflict');
  assert.deepEqual(uploaded.transactions, []);
  assert.deepEqual(uploaded.summary, { format: 'IndusInd mobile PDF', from: '2026-12-10', to: '2026-12-10',
    openingBalance: 5004.65, closingBalance: 5004.65, totalDebits: 0, totalCredits: 0, validated: true });
  assert.deepEqual(uploaded.pendingCutoffConflict, { cutoff: '2026-12-09', waitingClosing: 5254.65,
    uploadedCutoffClosing: 5004.65, newPeriodOpening: 5004.65, uploadedCutoffDifference: -250,
    statementBoundaryDifference: 0, difference: -250, waitingForDraftIds: [earlier.id] });
  assert.deepEqual(earlier, before, 'the earlier evidence and unresolved decision must not be rewritten');
});

test('an exact late bank row at the protected cutoff is carried forward once instead of becoming an opening difference', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const earlier = { ...draft('BRD-PERSONAL-LATE-CUTOFF-ROW', nature, account, '2098-08-30', '2098-11-30'),
    transactions: [{ date: '2098-08-30', description: 'Opening receipt', reference: 'OLD-001', debit: 0, credit: 23923.73, balance: 23923.73 }],
    summary: { from: '2098-08-30', to: '2098-11-30', openingBalance: 0, closingBalance: 23923.73,
      totalDebits: 0, totalCredits: 23923.73, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {},
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { LATE: { id: 'LATE', draftId: earlier.id, nature, account,
      from: '2098-08-30', to: '2098-11-30', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-11-30T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-late-cutoff-row.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-08-30,Opening receipt,OLD-001,,23923.73,23923.73',
    '2098-11-30,Late bank debit,LATE-250,250,,23673.73',
    '2098-12-01,New receipts,NEW-2400,,2400,26073.73'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-late-cutoff-row.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'late_cutoff_bank_rows');
  assert.equal(uploaded.cumulativeStatementTrim.lateCutoffRows, 1);
  assert.equal(uploaded.pendingCutoffConflict, null);
  const saved = read(), continuation = saved.bankReconciliationDrafts[uploaded.draft.id];
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier);
  assert.deepEqual(continuation.transactions.map(row=>[row.date,row.reference,row.debit,row.credit]), [
    ['2098-11-30','LATE-250',250,0], ['2098-12-01','NEW-2400',0,2400]
  ]);
  assert.deepEqual({opening:continuation.summary.openingBalance,debits:continuation.summary.totalDebits,credits:continuation.summary.totalCredits,closing:continuation.summary.closingBalance},
    {opening:23923.73,debits:250,credits:2400,closing:26073.73});
  assert.equal(saved.bankReconciliationApprovals.LATE.status, 'pending');
  assert.equal(uploaded.reconciliationConflicts.some(conflict=>conflict.type==='pending_cutoff_balance_conflict'), false);
});

test('an offsetting first-row direction normalization does not hide exact late cutoff rows', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const earlier = { ...draft('BRD-PERSONAL-BOUNDARY-NORMALIZATION', nature, account, '2098-09-01', '2098-11-30'),
    transactions: [
      { date: '2098-09-01', description: 'Boundary movement', reference: 'BOUNDARY-1000', debit: 0, credit: 1000, balance: 24743.03 },
      { date: '2098-11-30', description: 'Existing debit', reference: 'EXISTING-819', debit: 819.30, credit: 0, balance: 23923.73 }
    ],
    summary: { from: '2098-09-01', to: '2098-11-30', openingBalance: 23743.03, closingBalance: 23923.73,
      totalDebits: 819.30, totalCredits: 1000, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {},
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { NORMALIZED: { id: 'NORMALIZED', draftId: earlier.id, nature, account,
      from: '2098-09-01', to: '2098-11-30', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-11-30T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-boundary-normalized.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-09-01,Boundary movement,BOUNDARY-1000,1000,,24743.03',
    '2098-11-30,Existing debit,EXISTING-819,819.30,,23923.73',
    '2098-11-30,Late bank debit,LATE-250,250,,23673.73',
    '2098-12-01,New receipts,NEW-2400,,2400,26073.73'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-boundary-normalized.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'late_cutoff_bank_rows');
  assert.equal(uploaded.cumulativeStatementTrim.lateCutoffRows, 1);
  assert.deepEqual(uploaded.cumulativeStatementTrim.cutoffBoundaryNormalization, { reference: 'boundary1000', date: '2098-09-01', amount: 1000,
    priorOpening: 23743.03, latestOpening: 25743.03, balance: 24743.03 });
  const saved = read(),continuation=saved.bankReconciliationDrafts[uploaded.draft.id];
  assert.deepEqual(saved.bankReconciliationDrafts[earlier.id], earlier);
  assert.deepEqual(continuation.transactions.map(row=>[row.date,row.reference,row.debit,row.credit]), [
    ['2098-11-30','LATE-250',250,0], ['2098-12-01','NEW-2400',0,2400]
  ]);
  assert.deepEqual({opening:continuation.summary.openingBalance,debits:continuation.summary.totalDebits,credits:continuation.summary.totalCredits,closing:continuation.summary.closingBalance},
    {opening:23923.73,debits:250,credits:2400,closing:26073.73});
});

test('a queued next period does not request the earlier pending period ledger rows again', async () => {
  const nature = 'PERSONAL', account = 'ICICI Bank 0992';
  const earlier = { ...draft('BRD-PERSONAL-PRIOR-OWNERSHIP', nature, account, '2098-11-30', '2098-11-30'),
    transactions: [
      { date: '2098-11-30', description: 'Unrelated bank narration', reference: 'OLD-CUTOFF-219', debit: 219, credit: 0, balance: 23723.73 },
      { date: '2098-11-30', description: 'AJAY KUMAR payment OLD-CUTOFF-200', reference: 'OLD-CUTOFF-200', debit: 0, credit: 200, balance: 23923.73 }
    ],
    summary: { from: '2098-11-30', to: '2098-11-30', openingBalance: 23942.73, closingBalance: 23923.73,
      totalDebits: 219, totalCredits: 200, validated: true } };
  const store = Object.assign(clone(baseline), {
    expenses: { 'EX-PRIOR-CUTOFF': { id: 'EX-PRIOR-CUTOFF', nature, account, date: '2098-11-30', amount: 219,
      requestedAmount: 219, paidAmount: 219, status: 'paid', approvedAt: '2098-11-30T08:00:00.000Z', vendor: 'Different supplier',
      particulars: 'Different purchase description', ledger: 'Food & Drinks Expense', payments: [{ id: 'PAY-001', date: '2098-11-30', amount: 219, account }] } },
    receipts: [{ id: 'REC-PRIOR-CUTOFF', nature, account, date: '2098-11-30', amount: 200,
      source: 'AJAY KUMAR payment OLD-CUTOFF-200', bankReference: 'OLD-CUTOFF-200' }], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [],
    vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {},
    bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier },
    bankReconciliationApprovals: { PRIOR: { id: 'PRIOR', draftId: earlier.id, nature, account,
      from: '2098-11-30', to: '2098-11-30', status: 'pending', requestedBy: reviewer.username,
      requestedAt: '2098-11-30T12:00:00.000Z' } },
    openingBalances: { [account]: 0 }, openingBalancesByNature: { [nature]: { [account]: 0 } },
    physicalBankOpeningBalances: { [account]: 0 }, auditLog: [], auditSeq: 0
  });
  write(store);
  const csv = path.join(tempDir, 'personal-0992-prior-owned-ledger.csv');
  fs.writeFileSync(csv, [
    'Date,Narration,Reference,Debit,Credit,Balance',
    '2098-11-30,Unrelated bank narration,OLD-CUTOFF-219,219,,23723.73',
    '2098-11-30,AJAY KUMAR payment OLD-CUTOFF-200,OLD-CUTOFF-200,,200,23923.73',
    '2098-11-30,Late bank debit,LATE-250,250,,23673.73',
    '2098-12-01,New receipts,NEW-2400,,2400,26073.73'
  ].join('\n') + '\n');
  const uploaded = await createBankReconciliationDraft({ historicalContinuationRepair: true, filePath: csv, originalName: 'personal-0992-prior-owned-ledger.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.rows.filter(row=>row.app&&row.app.id==='REC-PRIOR-CUTOFF').length, 0, 'the earlier receipt remains only in its protected earlier period');
  assert.equal(uploaded.rows.filter(row=>row.app&&row.app.id==='EX-PRIOR-CUTOFF/PAY-001').length, 0, 'the earlier expense remains only in its protected earlier period');
  assert.equal(uploaded.summary.missing_in_bank||0, 0);
  assert.equal(uploaded.summary.missing_in_app, 2, 'only the genuinely late cutoff debit and next-day credit remain');
});
