'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { register } = require('../modules/vardhan-profit-estimates');

function harness() {
  let store = {
    expenses: { E: { amount: 100 } },
    receipts: [{ id: 'R', amount: 100 }],
    bankStatements: { B: { balance: 100 } },
    rentals: { allocations: [] },
    vardhanProfitEstimates: { '2026-11-01|2026-11-30': { mode: 'percentage', value: 30, revision: 1 } }
  };
  const routes = {};
  register({
    get: (path, callback) => routes['GET ' + path] = callback,
    post: (path, callback) => routes['POST ' + path] = callback
  }, {
    loadStore: () => store,
    saveStore: value => store = value,
    isOwner: req => req.user.role === 'owner',
    access: req => ['owner', 'accountant'].includes(req.user.role),
    audit: (store, _req, action, _type, _id, data) => (store.auditTrail ||= []).push({ action, ...data }),
    clock: () => new Date('2027-06-30T12:00:00Z')
  });
  return {
    get: () => store,
    call(method, input, role = 'owner') {
      let code = 200, data;
      routes[method + ' /api/expenses/rentals/profit-estimate']({ body: input, query: input, user: { role, username: role } }, {
        status(status) { code = status; return this; },
        json(response) { data = response; }
      });
      return { code, ...data };
    }
  };
}

const period = { from: '2026-11-01', to: '2026-11-30' };
const input = { ...period, annualTaxes: [{ year: 2026, amount: 120000, revision: 0 }] };

test('Owner saves a financial year once for all report ranges and corrections are audited', () => {
  const h = harness();
  const before = structuredClone(h.get());
  assert.equal(h.call('GET', period).years[0].amount, null, 'Legacy period estimates are not annual tax');
  assert.equal(h.call('POST', input, 'accountant').code, 403);
  assert.equal(h.call('POST', input).years[0].revision, 1);
  assert.deepEqual(h.call('GET', { from: '2026-12-05', to: '2027-03-31' }, 'accountant').years,
    [{ year: 2026, amount: 120000, revision: 1 }]);
  assert.deepEqual(h.call('GET', { from: '2027-04-01', to: '2027-04-30' }).years,
    [{ year: 2027, amount: null, revision: 0 }]);
  assert.equal(h.call('POST', input).code, 409);
  assert.equal(h.call('POST', { ...period, annualTaxes: [{ year: 2026, amount: 0, revision: 1 }] }).years[0].amount, 0);
  assert.equal(h.get().auditTrail[1].before.amount, 120000);
  for (const key of Object.keys(before)) assert.deepEqual(h.get()[key], before[key]);
});

test('annual tax rejects invalid dates, amounts and unrelated years without writing changes', () => {
  const h = harness();
  const before = structuredClone(h.get());
  for (const value of ['', -1, 1.001, null, true]) {
    assert.equal(h.call('POST', { ...period, annualTaxes: [{ year: 2026, amount: value, revision: 0 }] }).code, 400);
  }
  assert.equal(h.call('POST', { ...input, from: '2026-11-31' }).code, 400);
  assert.equal(h.call('POST', { ...input, to: '2027-07-01' }).code, 400);
  assert.equal(h.call('POST', { ...input, annualTaxes: [{ year: 2027, amount: 100, revision: 0 }] }).code, 400);
  assert.equal(h.call('GET', input, 'stranger').code, 403);
  assert.deepEqual(h.get(), before);
});

test('a stale financial year prevents partial changes in a report spanning two years', () => {
  const h = harness();
  const acrossYears = { from: '2027-03-01', to: '2027-04-30' };
  h.call('POST', { ...acrossYears, annualTaxes: [{ year: 2027, amount: 60000, revision: 0 }] });
  const before = structuredClone(h.get());
  const result = h.call('POST', { ...acrossYears, annualTaxes: [...input.annualTaxes, { year: 2027, amount: 120000, revision: 0 }] });
  assert.equal(result.code, 409);
  assert.deepEqual(h.get(), before);
});
