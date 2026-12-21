'use strict';
// Synthetic store only. These tests never read or write production accounting data.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'sanki-account-ledgers-'));
process.env.DATA_PATH = path.join(temp, 'data.json');
fs.writeFileSync(path.join(temp, 'expenses.json'), '{}');
for (const name of ['salary.json', 'salary-samast.json', 'credit-cards.json', 'procurement.json', 'sales.json', 'incentives.json', 'orders.json']) fs.writeFileSync(path.join(temp, name), '{}');
const { router } = require('../modules/expenses');
const file = path.join(temp, 'expenses.json');
test.after(() => fs.rmSync(temp, { recursive: true, force: true }));

function request(method, url, body = {}, user = { username: 'owner-test', role: 'owner', roles: ['owner'], permissions: { personalAccounting: true } }) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(url, 'https://example.test'), headers = {};
    const req = { method, path: parsed.pathname, url: parsed.pathname + parsed.search, originalUrl: parsed.pathname + parsed.search, baseUrl: '', body, query: Object.fromEntries(parsed.searchParams), params: {}, headers: {}, ip: '127.0.0.1', user, get() { return ''; } };
    let status = 200;
    const res = { statusCode: 200, headersSent: false, status(code) { status = code; this.statusCode = code; return this; }, setHeader(name, value) { headers[name] = value; }, getHeader(name) { return headers[name]; }, removeHeader(name) { delete headers[name]; }, json(value) { this.headersSent = true; resolve({ status, body: value, headers }); return this; }, send(value) { return this.json(value); }, end(value) { return this.json(value); } };
    router.handle(req, res, error => error ? reject(error) : resolve({ status: status === 200 ? 404 : status, body: undefined, headers }));
  });
}

test('Owner can create a typed entity ledger that becomes usable across account workflows without posting money', async () => {
  await request('GET', '/api/expenses/config');
  const before = JSON.parse(fs.readFileSync(file));
  const created = await request('POST', '/api/expenses/account-ledgers', { name: 'HDFC Bank 4321', nature: 'SAMAST', type: 'bank', teamAccess: true, note: 'New operating bank' });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  assert.equal(created.body.ledger.name, 'HDFC Bank 4321');
  assert.equal(created.body.ledger.nature, 'SAMAST');
  assert.equal(created.body.ledger.type, 'bank');
  assert.equal(created.body.ledger.createdBy, 'owner-test');
  assert.match(created.body.ledger.createdAt, /^\d{4}-\d{2}-\d{2}T/);
  const listed = created.body.ledgers.find(item => item.name === 'HDFC Bank 4321');
  assert.equal(listed.originKind, 'user_created');
  assert.equal(listed.createdBy, 'owner-test');
  const saved = JSON.parse(fs.readFileSync(file));
  assert.deepEqual(saved.expenses, before.expenses);
  assert.deepEqual(saved.transfers, before.transfers);
  assert.deepEqual(saved.receipts, before.receipts);
  assert.deepEqual(saved.openingBalances, before.openingBalances);
  assert.ok(saved.auditLog.some(event => event.action === 'ACCOUNT_LEDGER_CREATED' && event.subjectId === 'HDFC Bank 4321'));
  const config = await request('GET', '/api/expenses/config');
  for (const key of ['accountsByNature', 'bankAccountsByNature', 'reconciliationAccountsByNature', 'ledgerAccountsByNature', 'transferAccountsByNature', 'payingAccountsByNature']) assert.ok(config.body[key].SAMAST.includes('HDFC Bank 4321'), key);
  assert.equal(config.body.accountTypesByName['HDFC Bank 4321'], 'bank');
});

test('ledger catalog identifies built-in setup provenance without presenting it as a user-created ledger', async () => {
  const catalog = await request('GET', '/api/expenses/account-ledgers');
  const gaganCash = catalog.body.ledgers.find(item => item.nature === 'SANKI' && item.name === 'Gagan Sir Cash');
  const personalCash = catalog.body.ledgers.find(item => item.nature === 'PERSONAL' && item.name === 'Gagan Personal Cash');
  assert.equal(gaganCash.originKind, 'system_setup');
  assert.equal(gaganCash.createdAt, '2026-08-22T13:39:03+05:30');
  assert.equal(gaganCash.createdBy, 'SANKI');
  assert.equal(personalCash.originKind, 'system_setup');
  assert.equal(personalCash.createdAt, '2026-08-23T16:36:56+05:30');
  assert.equal(personalCash.createdBy, 'SANKI');
});

test('explicit cash type works even when the name does not contain the word cash', async () => {
  const created = await request('POST', '/api/expenses/account-ledgers', { name: 'Front Till One', nature: 'SANKI', type: 'cash', teamAccess: true, note: 'Retail counter drawer' });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const config = await request('GET', '/api/expenses/config');
  assert.equal(config.body.accountTypesByName['Front Till One'], 'cash');
  assert.ok(config.body.accountsByNature.SANKI.includes('Front Till One'));
  assert.equal(config.body.bankAccountsByNature.SANKI.includes('Front Till One'), false);
  const receipt = await request('POST', '/api/expenses/receipts', { nature: 'SANKI', account: 'Front Till One', amount: 25, receiptType: 'other_income', source: 'Synthetic walk-in', date: '2098-01-02', note: 'Owner counted and declared this physical receipt without external proof', proofs: [] });
  assert.equal(receipt.status, 200, JSON.stringify(receipt.body));
  assert.match(receipt.body.receipt.proofException, /Owner cash declaration/);
});

test('invalid entity, duplicate names and unauthorized PERSONAL setup fail without changing data', async () => {
  const before = fs.readFileSync(file, 'utf8');
  const invalid = await request('POST', '/api/expenses/account-ledgers', { name: 'Invalid book', nature: 'UNKNOWN', type: 'bank' });
  assert.equal(invalid.status, 403); assert.equal(fs.readFileSync(file, 'utf8'), before);
  const duplicate = await request('POST', '/api/expenses/account-ledgers', { name: 'Axis Bank 3448', nature: 'SANKI', type: 'bank' });
  assert.equal(duplicate.status, 409); assert.equal(fs.readFileSync(file, 'utf8'), before);
  const admin = { username: 'admin-test', role: 'admin', roles: ['admin'], permissions: {} };
  const personal = await request('POST', '/api/expenses/account-ledgers', { name: 'Private Cash Box', nature: 'PERSONAL', type: 'cash' }, admin);
  assert.equal(personal.status, 403); assert.equal(fs.readFileSync(file, 'utf8'), before);
});

test('linked ledger identity is protected while note/access edits and history-preserving archive remain available', async () => {
  const catalog = await request('GET', '/api/expenses/account-ledgers'), row = catalog.body.ledgers.find(item => item.name === 'HDFC Bank 4321');
  assert.ok(row && row.managed);
  const store = JSON.parse(fs.readFileSync(file));
  store.receipts.push({ id: 'REC-SYNTHETIC', nature: 'SAMAST', account: row.name, amount: 10, date: '2098-01-01', receiptType: 'other_income', category: 'Other Income', source: 'Synthetic' });
  fs.writeFileSync(file, JSON.stringify(store));
  const beforeIdentity = fs.readFileSync(file, 'utf8');
  const rename = await request('POST', '/api/expenses/account-ledgers/' + row.id + '/update', { name: 'Renamed Bank', nature: 'SAMAST', type: 'bank', teamAccess: true, note: 'Try rename' });
  assert.equal(rename.status, 409); assert.equal(fs.readFileSync(file, 'utf8'), beforeIdentity);
  const updated = await request('POST', '/api/expenses/account-ledgers/' + row.id + '/update', { name: row.name, nature: row.nature, type: row.type, teamAccess: false, note: 'Owner controlled after review' });
  assert.equal(updated.status, 200, JSON.stringify(updated.body)); assert.equal(updated.body.ledger.teamAccess, false);
  const archived = await request('POST', '/api/expenses/account-ledgers/' + row.id + '/archive', { active: false });
  assert.equal(archived.status, 200, JSON.stringify(archived.body)); assert.equal(archived.body.ledger.active, false);
  const after = JSON.parse(fs.readFileSync(file));
  assert.equal(after.receipts.find(item => item.id === 'REC-SYNTHETIC').account, row.name);
  assert.ok(after.auditLog.some(event => event.action === 'ACCOUNT_LEDGER_ARCHIVED' && event.subjectId === row.name));
  const config = await request('GET', '/api/expenses/config');
  assert.equal(config.body.accountsByNature.SAMAST.includes(row.name), false);
  assert.equal(config.body.reconciliationAccountsByNature.SAMAST.includes(row.name), false);
  const visible = await request('GET', '/api/expenses/account-ledgers');
  const retained = visible.body.ledgers.find(item => item.id === row.id);
  assert.equal(retained.active, false); assert.ok(retained.usageCount >= 1);
});

test('an unfinished reconciliation blocks archiving and preserves the entire store', async () => {
  const restoredCatalog = await request('GET', '/api/expenses/account-ledgers'), row = restoredCatalog.body.ledgers.find(item => item.name === 'HDFC Bank 4321');
  await request('POST', '/api/expenses/account-ledgers/' + row.id + '/archive', { active: true });
  const store = JSON.parse(fs.readFileSync(file));
  store.bankReconciliationDrafts['BRD-SYNTHETIC'] = { id: 'BRD-SYNTHETIC', nature: 'SAMAST', account: row.name, transactions: [], resolutions: {} };
  fs.writeFileSync(file, JSON.stringify(store));
  const before = fs.readFileSync(file, 'utf8'), blocked = await request('POST', '/api/expenses/account-ledgers/' + row.id + '/archive', { active: false });
  assert.equal(blocked.status, 409); assert.match(blocked.body.error, /unfinished reconciliation/); assert.equal(fs.readFileSync(file, 'utf8'), before);
});
