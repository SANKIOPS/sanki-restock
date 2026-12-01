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
const { router, createBankReconciliationDraft, appendPendingBankReconciliationContinuations } = require('../modules/expenses');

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

for (const scope of [
  { nature: 'SANKI', account: 'Axis Bank 3448', label: 'business' },
  { nature: 'PERSONAL', account: 'ICICI Bank 0993', label: 'personal' }
]) {
  test(scope.label + ' reconciliation can continue after the earlier period is submitted, without posting out of order', async () => {
    const { earlier, later } = seed(scope.nature, scope.account);
    const blocked = await invoke('POST', '/api/expenses/bank-statements/finalize', { body: { draftId: later.id }, user: reviewer });
    assert.equal(blocked.status, 409, JSON.stringify(blocked.body));
    assert.equal(blocked.body.earlierDraftId, earlier.id);
    assert.match(blocked.body.error, /Submit the earlier reconciliation/);

    const first = await invoke('POST', '/api/expenses/bank-statements/finalize', { body: { draftId: earlier.id }, user: reviewer });
    assert.equal(first.status, 202, JSON.stringify(first.body));
    assert.equal(first.body.approvalPending, true);
    assert.deepEqual(read().bankStatements, {}, 'submission must not post accounting');

    const second = await invoke('POST', '/api/expenses/bank-statements/finalize', { body: { draftId: later.id }, user: reviewer });
    assert.equal(second.status, 202, JSON.stringify(second.body));
    assert.equal(second.body.approvalPending, true);
    assert.deepEqual(read().bankStatements, {}, 'queued later submission must not post accounting');

    const view = await invoke('GET', '/api/expenses/bank-statements', {
      query: { nature: scope.nature, account: scope.account, draftId: later.id }, user: reviewer
    });
    assert.equal(view.status, 200, JSON.stringify(view.body));
    assert.equal(view.body.draft.workflowStatus, 'waiting_approval');
    assert.deepEqual(view.body.draftOptions.map(item => item.status), ['waiting_approval', 'waiting_approval']);
    assert.equal(view.body.draftQueue.length, 2);
    const queuedEarlier = view.body.draftQueue.find(item => item.draftId === earlier.id);
    assert.ok(queuedEarlier.inlineView, 'the earlier unfinished period is included inline with the selected period');
    assert.equal(queuedEarlier.inlineView.rows.length, 0);

    const outOfOrder = await invoke('POST', '/api/expenses/bank-statements/finalize', {
      body: { draftId: later.id, approveRequestId: second.body.approval.id, approveCurrentState: true }, user: owner
    });
    assert.equal(outOfOrder.status, 409, JSON.stringify(outOfOrder.body));
    assert.equal(outOfOrder.body.earlierDraftId, earlier.id);
    assert.match(outOfOrder.body.error, /Final posting remains oldest-first/);
    assert.deepEqual(read().bankStatements, {}, 'Owner cannot create a later balance anchor first');

    const approveFirst = await invoke('POST', '/api/expenses/bank-statements/finalize', {
      body: { draftId: earlier.id, approveRequestId: first.body.approval.id, approveCurrentState: true }, user: owner
    });
    assert.equal(approveFirst.status, 200, JSON.stringify(approveFirst.body));
    const approveSecond = await invoke('POST', '/api/expenses/bank-statements/finalize', {
      body: { draftId: later.id, approveRequestId: second.body.approval.id, approveCurrentState: true }, user: owner
    });
    assert.equal(approveSecond.status, 200, JSON.stringify(approveSecond.body));
    const saved = read();
    assert.equal(saved.bankReconciliationDrafts[earlier.id], undefined);
    assert.equal(saved.bankReconciliationDrafts[later.id], undefined);
    assert.equal(saved.bankReconciliationApprovals[first.body.approval.id].status, 'approved');
    assert.equal(saved.bankReconciliationApprovals[second.body.approval.id].status, 'approved');
  });
}

test('the ledger screen explains the non-blocking approval queue', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /Waiting for Owner approval/);
  assert.match(html, /does not block the next statement/);
  assert.match(html, /Final posting remains oldest-first/);
  assert.match(html, /Combined unfinished reconciliation/);
  assert.match(html, /All unfinished periods are shown together; nothing is discarded/);
  assert.match(html, /Cutoff balance needs resolution/);
  assert.match(html, /No adjustment was created; final posting is blocked/);
});

test('a later personal-bank statement extends the same draft and preserves its reviewed decisions', async () => {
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-next-day.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.extendedPendingApproval, true);
  assert.equal(uploaded.merged, true);
  const saved = read(), ids = Object.keys(saved.bankReconciliationDrafts);
  assert.deepEqual(ids, [earlier.id]);
  const combined = saved.bankReconciliationDrafts[earlier.id];
  assert.equal(combined.summary.from, '2098-02-01');
  assert.equal(combined.summary.to, '2098-02-02');
  assert.equal(combined.summary.closingBalance, 150);
  assert.deepEqual(combined.transactions.map(row => row.reference), ['OLD-001', 'NEXT-001']);
  assert.deepEqual(combined.resolutions['bank-0'], earlier.resolutions['bank-0'], 'the reviewed earlier row keeps the same row ID and decision');
  assert.equal(saved.bankReconciliationApprovals['BRA-PERSONAL-UPLOAD'].status, 'superseded');
  assert.match(saved.bankReconciliationApprovals['BRA-PERSONAL-UPLOAD'].supersededReason, /extended with a later verified statement period/i);
  assert.deepEqual(saved.bankStatements, {}, 'uploading the next period does not post accounting');
});

test('an existing split 7883-style queue is migrated into one continuous reviewed draft', () => {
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
  const state = Object.assign(clone(baseline), { expenses: {}, receipts: [], transfers: [], adjustments: [], reconciliationExpenses: [], bankTruthMovements: [], vendorAdvances: [], vendorOpeningPayables: [], receivables: {}, loanRepayments: [], salesRefunds: [], bankStatements: {}, bankDateOverrides: {}, bankReconciliationLinks: {}, bankReconciliationDrafts: { [earlier.id]: earlier, [later.id]: later }, bankReconciliationApprovals: { APPROVAL: { id: 'APPROVAL', draftId: earlier.id, nature, account, from: '2098-11-28', to: '2098-11-29', status: 'pending', requestedBy: reviewer.username, requestedAt: '2098-11-30T10:00:00.000Z' } }, auditLog: [], auditSeq: 0 });
  const combined = appendPendingBankReconciliationContinuations(state, earlier, [later], 'system');
  assert.equal(combined.id, earlier.id);
  assert.deepEqual(Object.keys(state.bankReconciliationDrafts), [earlier.id]);
  assert.deepEqual(combined.transactions.map(row => row.reference), ['OLD-10000', 'NEW-210', 'NEW-165']);
  assert.deepEqual(combined.resolutions['bank-0'], earlier.resolutions['bank-0']);
  assert.deepEqual(combined.summary, { from: '2098-11-28', to: '2098-11-30', openingBalance: 26051.45, closingBalance: 15676.45, totalDebits: 10375, totalCredits: 0, validated: true });
  assert.equal(state.bankReconciliationApprovals.APPROVAL.status, 'superseded');
  assert.ok(state.auditLog.some(event => event.action === 'BANK_RECONCILIATION_PENDING_PERIOD_EXTENDED'));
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-cumulative.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.extendedPendingApproval, true);
  assert.equal(uploaded.merged, true);
  assert.equal(uploaded.cumulativeStatementTrim.verifiedRepeatedRows, 2);
  assert.equal(uploaded.cumulativeStatementTrim.retainedRows, 1);
  const saved = read(), combined = saved.bankReconciliationDrafts[earlier.id];
  assert.deepEqual(Object.keys(saved.bankReconciliationDrafts), [earlier.id]);
  assert.deepEqual(combined.transactions.map(row => row.date), ['2098-08-30', '2098-11-30', '2098-12-01']);
  assert.deepEqual(combined.summary, { from: '2098-08-30', to: '2098-12-01', openingBalance: 0,
    closingBalance: 130, totalDebits: 20, totalCredits: 150, validated: true, format: 'CSV' });
  assert.equal(saved.bankReconciliationApprovals['BRA-PERSONAL-CUMULATIVE'].status, 'superseded');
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-reformatted-history.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'financials_and_running_balance');
  const saved = read(), combined = saved.bankReconciliationDrafts[earlier.id];
  assert.deepEqual(Object.keys(saved.bankReconciliationDrafts), [earlier.id]);
  assert.deepEqual(combined.transactions.map(row => row.date), ['2098-08-30', '2098-12-01']);
  assert.equal(combined.transactions[0].description, earlier.transactions[0].description, 'the retained earlier evidence is not replaced by reformatted narration');
  assert.equal(combined.summary.closingBalance, 150);
  assert.equal(saved.bankReconciliationApprovals.REFORMATTED.status, 'superseded');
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-shifted-window.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'cutoff_closing_continuity');
  const saved = read(), combined = saved.bankReconciliationDrafts[earlier.id];
  assert.deepEqual(Object.keys(saved.bankReconciliationDrafts), [earlier.id]);
  assert.deepEqual(combined.transactions.map(row => row.date), ['2098-08-30', '2098-11-30', '2098-12-01']);
  assert.equal(combined.summary.openingBalance, 0);
  assert.equal(combined.summary.closingBalance, 130);
  assert.equal(saved.bankReconciliationApprovals.CUTOFF.status, 'superseded');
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-changed-history.csv',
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-late-cutoff-row.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'late_cutoff_bank_rows');
  assert.equal(uploaded.cumulativeStatementTrim.lateCutoffRows, 1);
  assert.equal(uploaded.pendingCutoffConflict, null);
  const saved = read(), combined = saved.bankReconciliationDrafts[earlier.id];
  assert.deepEqual(Object.keys(saved.bankReconciliationDrafts), [earlier.id]);
  assert.deepEqual(combined.transactions.map(row=>[row.date,row.reference,row.debit,row.credit]), [
    ['2098-08-30','OLD-001',0,23923.73], ['2098-11-30','LATE-250',250,0], ['2098-12-01','NEW-2400',0,2400]
  ]);
  assert.deepEqual({opening:combined.summary.openingBalance,debits:combined.summary.totalDebits,credits:combined.summary.totalCredits,closing:combined.summary.closingBalance},
    {opening:0,debits:250,credits:26323.73,closing:26073.73});
  assert.equal(saved.bankReconciliationApprovals.LATE.status, 'superseded');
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-boundary-normalized.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.cumulativeStatementTrim.repeatedMatchBasis, 'late_cutoff_bank_rows');
  assert.equal(uploaded.cumulativeStatementTrim.lateCutoffRows, 1);
  assert.deepEqual(uploaded.cumulativeStatementTrim.cutoffBoundaryNormalization, { reference: 'boundary1000', date: '2098-09-01', amount: 1000,
    priorOpening: 23743.03, latestOpening: 25743.03, balance: 24743.03 });
  const combined = read().bankReconciliationDrafts[earlier.id];
  assert.deepEqual(combined.transactions.map(row=>[row.date,row.reference,row.debit,row.credit]), [
    ['2098-09-01','BOUNDARY-1000',0,1000], ['2098-11-30','EXISTING-819',819.30,0],
    ['2098-11-30','LATE-250',250,0], ['2098-12-01','NEW-2400',0,2400]
  ]);
  assert.deepEqual({opening:combined.summary.openingBalance,debits:combined.summary.totalDebits,credits:combined.summary.totalCredits,closing:combined.summary.closingBalance},
    {opening:23743.03,debits:1069.30,credits:3400,closing:26073.73});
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
  const uploaded = await createBankReconciliationDraft({ filePath: csv, originalName: 'personal-0992-prior-owned-ledger.csv',
    account, nature, username: reviewer.username, device: 'Web' });
  assert.equal(uploaded.success, true, JSON.stringify(uploaded));
  assert.equal(uploaded.rows.filter(row=>row.app&&row.app.id==='REC-PRIOR-CUTOFF').length, 1, 'the earlier receipt remains matched once inside the combined reconciliation');
  assert.equal(uploaded.rows.filter(row=>row.app&&row.app.id==='EX-PRIOR-CUTOFF/PAY-001').length, 1, 'the earlier unique automatic match remains present once inside the combined reconciliation');
  assert.equal(uploaded.summary.missing_in_bank||0, 0);
  assert.equal(uploaded.summary.missing_in_app, 2, 'only the genuinely late cutoff debit and next-day credit remain');
});
