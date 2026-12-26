'use strict';

const { createHash } = require('node:crypto');
const accounts = ['IndusInd Bank 7883', 'ICICI Bank 0992', 'ICICI Bank 0993'];
const entities = ['SANKI', 'SAMAST', 'PERSONAL'];
const supported = account => accounts.includes(account);
const entity = value => typeof value === 'string' && entities.includes(value.trim().toUpperCase()) ? value.trim().toUpperCase() : '';
const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
const rowsOf = record => [...(record.reconciliationRows || []), ...(record.carriedReconciliationRows || [])];

function key(account, bank, signature) {
  if (!supported(account) || !bank || !/^\d{4}-\d{2}-\d{2}$/.test(bank.date)) return '';
  const debit = Number(bank.debit || 0), credit = Number(bank.credit || 0);
  if (!Number.isFinite(debit + credit) || !((debit > 0 && credit === 0) || (credit > 0 && debit === 0))) return '';
  const hasReference = /[A-Za-z0-9]/.test(String(bank.reference || ''));
  if (!hasReference && !(String(bank.description || '').trim() && bank.balance != null && Number.isFinite(Number(bank.balance)))) return '';
  return digest([account, signature(bank)]);
}

function project(store, account, bookNature, rows, signature, transferById) {
  if (!supported(account)) return rows;
  const keys = rows.map(row => key(account, row.bank, signature)), counts = new Map();
  for (const id of keys) counts.set(id, (counts.get(id) || 0) + 1);
  return rows.map((row, index) => {
    if (!row.bank) return row;
    const id = keys[index], unique = !!id && counts.get(id) === 1;
    const picked = unique ? store.bankBusinessEntities?.[id] : null;
    const app = row.app || row.ledger, resolution = row.resolution, tag = row.entityTag || row.previousOwnership;
    const transfer = transferById?.get(app?.id || resolution?.transferId);
    const exactLink = ['matched', 'resolved', 'already_reconciled'].includes(row.status)
      || Boolean(row.ledger && row.linkedRecordIds?.includes(row.ledger.id) && !row.reopenedAt);
    // Only held/confirmed sources can supply attribution. Suggested matches
    // may still replace their source, so their entity is never presented as saved.
    const saved = entity(picked?.nature || resolution?.businessNature || transfer?.businessNature || row.entityAssignment?.nature || tag?.reportingNature || row.businessNature);
    const source = exactLink ? entity(app?.businessNature) : '';
    const bankNature = tag?.sourceConflict ? '' : entity(tag?.nature || row.bank.transactionNature || (account === accounts[0] ? '' : bookNature));
    return {
      ...row, bankAttribution: {
        businessNature: saved || source,
        bankNature,
        bankConflict: Boolean(tag?.sourceConflict),
        editable: unique
      }
    };
  });
}

function register(router, deps) {
  router.post('/api/expenses/bank-statements/set-business-entity', (req, res) => {
    const body = req.body || {}, { account, items } = body;
    const bookNature = entity(body.nature), nature = entity(body.targetNature), reason = typeof body.reason === 'string' ? body.reason.trim() : '';
    const fail = (status, error) => res.status(status).json({ success: false, error });
    if (!supported(account) || !deps.canEdit(req, account)) return fail(403, 'You cannot change the business entity for this bank account.');
    if (!bookNature || !nature || reason.length < 10 || reason.length > 2000) return fail(400, 'Choose a business entity and explain the change in 10 to 2,000 characters.');
    if (!Array.isArray(items) || !items.length || items.length > 200) return fail(400, 'Select between 1 and 200 bank transactions.');
    const store = deps.loadStore();
    if (!deps.canAccess(req, store, bookNature, account)) return fail(403, 'You cannot access this bank reconciliation.');
    const book = store.bankStatements?.[deps.bookKey(bookNature, account)], views = new Map(), keys = new Set(), changes = [];

    for (const item of items) {
      if (!item || typeof item.rowId !== 'string' || Boolean(item.draftId) === Boolean(item.recordId)) return fail(400, 'Each selection must identify one bank row.');
      const draft = item.draftId && store.bankReconciliationDrafts?.[item.draftId];
      const record = item.recordId && book?.imports?.find(value => value.id === item.recordId);
      if (!record && (!draft || draft.account !== account || entity(draft.nature) !== bookNature)) return fail(409, 'A selected bank period changed or is unavailable.');
      const viewKey = draft ? 'draft:' + draft.id : 'record:' + record.id;
      if (!views.has(viewKey)) views.set(viewKey, draft ? deps.readDraft(store, draft).rows : deps.readHistory(store, account, bookNature, record));
      const rows = views.get(viewKey) || [], selected = rows.filter(row => row.id === item.rowId && row.bank), row = selected[0];
      const id = key(account, row?.bank, deps.signature);
      if (selected.length !== 1 || !id || !row.bankAttribution?.editable || keys.has(id)) return fail(409, 'A selected bank row is missing, ambiguous or selected more than once.');
      keys.add(id);
      const before = store.bankBusinessEntities?.[id] || null;
      const linkedRecordIds = [...new Set([...(row.linkedRecordIds || []), row.app?.id, row.ledger?.id].filter(Boolean))].sort();
      changes.push({
        id, rowId: row.id, viewKey, before, date: row.bank.date, reference: row.bank.reference || '',
        amount: Number(row.bank.debit || 0) + Number(row.bank.credit || 0), fromNature: row.bankAttribution.businessNature,
        bankNature: row.bankAttribution.bankNature, toNature: nature, linkedRecordIds
      });
    }

    const fingerprint = digest([account, bookNature, nature, reason, changes]);
    const updated = changes.filter(change => change.before?.nature !== nature);
    if (body.dryRun === true) return res.json({ success: true, fingerprint, updated: updated.length, changes });
    if (body.dryRun !== false || body.fingerprint !== fingerprint) return fail(409, 'The reviewed bank rows changed. Preview the business entity changes again.');
    const at = new Date().toISOString(), by = req.user.username;
    if (updated.length) store.bankBusinessEntities ||= {};
    for (const change of updated) {
      store.bankBusinessEntities[change.id] = { nature, reason, at, by };
      deps.audit(store, req, 'BANK_BUSINESS_ENTITY_CHANGED', 'bank_business_entity', change.id, {
        nature, account, rowId: change.rowId, statement: change.viewKey, reference: change.reference,
        date: change.date, linkedRecordIds: change.linkedRecordIds, before: change.before,
        after: store.bankBusinessEntities[change.id], note: reason
      });
    }
    if (updated.length) deps.saveStore(store);
    return res.json({ success: true, updated: updated.length });
  });
}

module.exports = { entity, project, register, supported, rowsOf };
