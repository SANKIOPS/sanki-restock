'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'sanki-entity-setup-'));
const file = path.join(directory, 'expenses.json');
process.env.DATA_PATH = path.join(directory, 'data.json');
process.env.TELEGRAM_BOT_TOKEN = '';
fs.writeFileSync(file, '{}');
const rentalSource = require.resolve('../modules/rental-source.json');
require.cache[rentalSource] = {
  id: rentalSource, filename: rentalSource, loaded: true,
  exports: { id: 'SYNTHETIC-ENTITIES', asOf: '2098-01-01', rows: [] }
};
const { router } = require('../modules/expenses');
const ledgerDate = '2026-11-15';
const range = { from: '2026-11-01', to: '2026-11-30' };
const admin = { role: 'admin', roles: ['admin'], username: 'prashant' };
const owner = { role: 'owner', roles: ['owner'], username: 'test-owner' };

function request(method, url, body = {}, user = owner) {
  const query = method === 'GET' ? body : {};
  return new Promise((resolve, reject) => {
    const req = { method, path: url, url, originalUrl: url, baseUrl: '', query, body, user, headers: {}, get: () => '' };
    const res = {
      statusCode: 200, set() { return this; }, setHeader() {}, getHeader() {}, removeHeader() {},
      status(code) { this.statusCode = code; return this; },
      json(data) { resolve({ status: this.statusCode, data }); },
      end() { resolve({ status: this.statusCode }); }
    };
    router.handle(req, res, error => reject(error || Error('Missing route ' + url)));
  });
}
function snapshot() { return JSON.parse(fs.readFileSync(file, 'utf8')); }
test.after(() => fs.rmSync(directory, { recursive: true, force: true }));

test('the Owner creates a private entity, classifies and approves an expense, and reports its actual payment', async () => {
  const cfg = await request('GET', '/api/expenses/config');
  assert.equal(cfg.status, 200);
  assert.equal((await request('GET', '/api/expenses/entities', {}, admin)).status, 403);
  assert.equal((await request('POST', '/api/expenses/entities', { name: 'Workroom' }, admin)).status, 403);
  assert.equal((await request('POST', '/api/expenses/entities', { name: '  vardhan ' })).status, 409);

  const before = snapshot();
  const created = await request('POST', '/api/expenses/entities', { name: '  Workroom  North ' });
  assert.equal(created.status, 201, JSON.stringify(created.data));
  assert.equal(created.data.entity.name, 'Workroom North');
  const { id: entity } = created.data.entity;
  assert.equal((await request('POST', '/api/expenses/entities', { name: 'workroom north' })).status, 409);
  for (const key of ['expenses', 'receipts', 'transfers', 'accountLedgers', 'bankStatements']) {
    assert.deepEqual(snapshot()[key], before[key]);
  }
  const config = (await request('GET', '/api/expenses/config')).data;
  assert.ok(config.natures.includes(entity));
  assert.equal(config.entityNames[entity], 'Workroom North');
  const staff = (await request('GET', '/api/expenses/config', {}, admin)).data;
  assert.ok(!staff.natures.includes(entity));
  assert.equal(staff.entityNames[entity], undefined);
  assert.equal((await request('GET', '/api/expenses/compact-report', { ...range, entity }, admin)).status, 403);

  const account = 'Workroom North Cash';
  const madeLedger = await request('POST', '/api/expenses/account-ledgers', { nature: entity, name: account, type: 'cash', teamAccess: true });
  assert.equal(madeLedger.status, 200, JSON.stringify(madeLedger.data));
  assert.equal(madeLedger.data.ledger.teamAccess, false);
  assert.equal((await request('POST', '/api/expenses/accounts/remove', { name: account }, admin)).status, 403);

  const initial = { name: 'Test Repair', group: 'Test Maintenance', type: 'variable' };
  const revised = { name: 'Test Tool', group: 'Test Equipment', type: 'variable' };
  for (const category of [initial, revised]) {
    assert.equal((await request('POST', '/api/expenses/category-groups', { name: category.group })).status, 200);
    assert.equal((await request('POST', '/api/expenses/custom-ledgers', category)).status, 200);
  }
  const bill = {
    nature: entity, date: ledgerDate, amount: 125, particulars: 'Synthetic maintenance',
    ledger: initial.name, bill: 'printed', billPhoto: '/api/expenses/photo/owner-fixture.jpg',
    paymentType: 'Cash', vendor: 'Workroom Vendor', vendorPhone: '+919876543210'
  };
  assert.equal((await request('POST', '/api/expenses', bill, admin)).status, 403);
  const submission = await request('POST', '/api/expenses', bill);
  assert.equal(submission.status, 200, JSON.stringify(submission.data));
  const id = submission.data.expense.id;
  assert.equal((await request('POST', '/api/expenses/' + id + '/approve', { expectedStatus: 'pending' }, admin)).status, 403);
  const update = await request('POST', '/api/expenses/' + id, { ledger: revised.name });
  assert.equal(update.status, 200, JSON.stringify(update.data));
  assert.equal(update.data.expense.categoryGroup, revised.group);
  const approval = await request('POST', '/api/expenses/' + id + '/approve', { expectedStatus: 'pending' });
  assert.equal(approval.status, 200, JSON.stringify(approval.data));
  assert.equal(approval.data.expense.nature, entity);
  const paid = await request('POST', '/api/expenses/' + id + '/pay', {
    account, amount: 125, date: ledgerDate, paymentType: 'Cash', paymentProof: '/api/expenses/photo/owner-fixture-pay.jpg'
  });
  assert.equal(paid.status, 200, JSON.stringify(paid.data));

  const report = await request('GET', '/api/expenses/compact-report', { ...range, entity });
  assert.equal(report.status, 200, JSON.stringify(report.data));
  assert.equal(report.data.entityNames[entity], 'Workroom North');
  assert.equal(report.data.expenseRows[0].amount, 125);
  assert.equal(report.data.expenseRows[0].categoryGroup, revised.group);
  assert.equal((await request('GET', '/api/expenses/' + id, {}, admin)).status, 403);
  const combined = await request('GET', '/api/expenses/compact-report', { ...range, entity: 'ALL' }, admin);
  assert.equal(combined.status, 200);
  assert.ok(!combined.data.expenseRows.some(row => row.expenseEntity === entity));
});
