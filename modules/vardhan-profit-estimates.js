'use strict';

const calculator = require('../public/vardhan-profit-calculator');
const { validDate } = require('./pnl-report');
const { indiaDate } = require('./rental-register');
const path = '/api/expenses/rentals/profit-estimate';

function context(store, from, to) {
  const years = calculator.yearsFor(from, to).map(year => {
    const record = store.vardhanAnnualIncomeTax?.[year];
    return { year, amount: record?.amount ?? null, revision: record?.revision ?? 0 };
  });
  return { from, to, years };
}

function register(router, { loadStore, saveStore, isOwner, access, audit, clock }) {
  function dates(input) {
    const from = String(input.from || '');
    const to = String(input.to || '');
    if (!validDate(from) || !validDate(to) || from < '2026-08-01' || from > to || to > indiaDate(clock())) {
      throw Error('Choose a valid report period.');
    }
    return { from, to };
  }

  router.get(path, (req, res) => {
    if (!access(req)) return res.status(403).json({ success: false, error: 'You cannot view VARDHAN income tax.' });
    try {
      const { from, to } = dates(req.query);
      return res.json({ success: true, ...context(loadStore(), from, to), canSave: isOwner(req) });
    } catch (error) {
      return res.status(400).json({ success: false, error: error.message });
    }
  });

  router.post(path, (req, res) => {
    if (!isOwner(req)) return res.status(403).json({ success: false, error: 'Only the Owner can save annual income tax amounts.' });
    try {
      const body = req.body || {};
      const { from, to } = dates(body);
      const store = structuredClone(loadStore());
      const { years } = context(store, from, to);
      const changes = body.annualTaxes;
      if (!Array.isArray(changes) || !changes.length || changes.length > years.length ||
          new Set(changes.map(change => change?.year)).size !== changes.length) {
        throw Error('Enter annual income tax for a financial year in this report.');
      }

      store.vardhanAnnualIncomeTax ||= {};
      for (const change of changes) {
        const year = years.find(record => record.year === change?.year);
        if (!year) throw Error('Choose a financial year in this report.');
        if (change.revision !== year.revision) {
          return res.status(409).json({ success: false, error: 'An annual tax amount changed. Refresh the report before saving.' });
        }
        const amount = calculator.validateAmount(change.amount);
        if (year.amount === amount) continue;
        const before = store.vardhanAnnualIncomeTax[year.year] || null;
        const after = { amount, revision: year.revision + 1, updatedAt: clock().toISOString(), updatedBy: req.user.username };
        store.vardhanAnnualIncomeTax[year.year] = after;
        audit(store, req, 'VARDHAN_ANNUAL_INCOME_TAX_SAVED', 'annual_income_tax', String(year.year), {
          before, after, from, to, note: 'Report calculation only. No accounting payment was recorded.'
        });
      }
      saveStore(store);
      return res.json({ success: true, ...context(store, from, to), canSave: true });
    } catch (error) {
      return res.status(400).json({ success: false, error: error.message });
    }
  });
}

module.exports = { context, register };
