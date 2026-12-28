'use strict';

const { list, active } = require('./samast-rental-workflow');
const { firstMonth } = require('./samast-gst-ledger');

function allocationsForTaxMonth(allocations,saved,split){
  const rows=list(allocations),principalMonths=[...new Set(rows.filter(p=>(p.kind||'liability')==='liability'&&p.month).map(p=>p.month))];
  const splitTime=split?.updatedAt||split?.createdAt||'',assignmentTime=saved?.updatedAt||'';
  // A later whole-payment month assignment supersedes a stale single-month
  // tenant split, but never rewrites an intentional multi-month or newer split.
  if(!saved?.month||principalMonths.length>1||splitTime&&assignmentTime&&splitTime>assignmentTime)return rows.map(p=>({...p}));
  return rows.map(p=>({...p,month:saved.month,monthSource:'saved_payment_month'}));
}

function sources(store, today = '9999-12-31') {
  const taxKind = require('./samast-profit').taxKind;
  const match = r => active(r) && (r.reportingNature || r.nature) === 'SAMAST' && taxKind(r) === 'gstPaid';
  const reconciliationExpenses = list(store.reconciliationExpenses).filter(match);
  const virtual = {
    ...store,
    expenses: Object.fromEntries(Object.entries(store.expenses || {}).filter(([, r]) => match(r)).map(([id, r]) => [id, { ...r, nature: 'SANKI' }])),
    reconciliationExpenses: reconciliationExpenses.map(r => ({ ...r, nature: 'SANKI' })),
    receipts: [], salesRefunds: [], receivables: {}, vendorAdvances: [], expenseRefunds: [], loanRepayments: []
  };
  const firstDay = firstMonth + '-01';
  const report = require('./pnl-report').buildReport({
    expenses: virtual, orders: { orders: {}, dispatch: {} }, manualSales: { sales: [] }, purchases: { pos: {} },
    salary: {}, incentives: { payments: [] }, lineCorrections: {}, shopifyCosts: { items: [] }
  }, { from: firstDay, to: today, start: firstDay, channel: 'All' });
  const rentals = store.rentals || {};
  const mapping = new Map(list(rentals.gstPaymentMonths).map(entry => [entry.sourceId, entry]));
  const splits = new Map(list(rentals.gstAllocations).map(entry => [entry.sourceId, entry]));
  const external = new Map(reconciliationExpenses.map(entry => [entry.id, entry]));
  const result = report.transactions.filter(row => row.expenses > 0 && row.kind !== 'expense_confirmation')
    .map(row => ({
      id: row.id, date: row.date, amount: row.expenses,
      description: row.description || row.particulars || row.category, reference: row.reference, proof: row.proof
    }))
    .concat(list(rentals.taxLedger).filter(row => active(row) && row.date >= firstDay && row.date <= today && row.tax === 'gst' && row.kind === 'payment')
      .map(row => ({ id: row.id, date: row.date, amount: row.amount, description: row.reason, reference: row.reference, proof: row.proof, manual: row })));

  return result.map(({ manual, ...payment }) => {
    const source = store.expenses?.[payment.id.split('/')[0]] || external.get(payment.id.split('/')[0]);
    const saved = mapping.get(payment.id);
    const split = splits.get(payment.id);
    const expenseAllocations = list(source?.gstAllocations);
    const allocationsForPayment = Math.round(expenseAllocations.reduce((total, portion) => total + Number(portion.amount), 0) * 100) === Math.round(payment.amount * 100) ? expenseAllocations : [];
    const allocations = split?.allocations || manual?.allocations || (manual?.tenancyId
      ? [{ kind: 'liability', tenancyId: manual.tenancyId, month: manual.month, amount: manual.amount }]
      : allocationsForPayment);
    return {
      ...payment, month: saved?.month || manual?.month || payment.date.slice(0, 7),
      monthAssigned: !!(saved?.month || manual?.month), monthReason: saved?.reason || manual?.reason || '',
      proof: split?.proof || payment.proof || source?.billPhoto || '', allocations: allocationsForTaxMonth(allocations,saved,split)
    };
  });
}

module.exports = { sources, allocationsForTaxMonth };
