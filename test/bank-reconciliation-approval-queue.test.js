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
const { router } = require('../modules/expenses');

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
});
