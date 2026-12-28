'use strict';

const { list, active, month: validMonth } = require('./samast-rental-workflow');

const firstMonth = '2026-08';
const paise = amount => Math.round(Number(amount || 0) * 100);
const sum = (rows, key) => rows.reduce((total, row) => total + paise(row[key]), 0);

function build(store, { from, to, charges, payments }) {
  const rentals = store.rentals || {};
  const opening = rentals.gstOpeningBalance || null;
  const throughMonth = to.slice(0, 7);
  const buckets = new Map();
  const bucket = taxMonth => {
    if (!buckets.has(taxMonth)) buckets.set(taxMonth, { charges: [], payments: [], adjustments: [] });
    return buckets.get(taxMonth);
  };

  for (const charge of charges) {
    const taxMonth = charge.date.slice(0, 7);
    if (taxMonth < firstMonth || !charge.gstExpected) continue;
    bucket(taxMonth).charges.push({
      id: charge.id, tenant: charge.tenant, floor: charge.floor, date: charge.date,
      baseRent:charge.baseDue,tenancyId:charge.tenancyId,gstin: charge.gstin || '', amount: charge.gstExpected, proof: charge.leaseProof || ''
    });
  }

  for (const entry of list(rentals.taxLedger)) {
    if (!active(entry) || entry.tax !== 'gst' || !['adjustment', 'amendment'].includes(entry.kind) || entry.date > to) continue;
    const taxMonth = entry.month || entry.date.slice(0, 7);
    if (taxMonth < firstMonth) continue;
    bucket(taxMonth).adjustments.push({ ...entry, amount: entry.effect === 'decrease' ? -entry.amount : entry.amount });
  }

  const review = [];
  for (const payment of payments) {
    const portions = payment.allocations;
    if (portions.length && sum(portions, 'amount') !== paise(payment.amount)) {
      review.push(payment.id);
      continue;
    }
    const items = portions.length ? portions : [{ kind: 'liability', amount: payment.amount }];
    const splitMonths = [...new Set(items.filter(item => (item.kind || 'liability') === 'liability' && validMonth(item.month)).map(item => item.month))];
    const wholePaymentMonth = payment.monthAssigned || splitMonths.length !== 1 ? payment.month : splitMonths[0];
    for (const item of items) {
      const kind = item.kind || 'liability';
      const taxMonth = item.month || (kind === 'liability' ? payment.month : wholePaymentMonth);
      const ledgerMonth = taxMonth < firstMonth ? firstMonth : taxMonth > throughMonth ? throughMonth : taxMonth;
      bucket(ledgerMonth).payments.push({
        id: payment.id, date: payment.date, reference: payment.reference, description: payment.description,
        taxMonth, amount: item.amount, kind, proof: payment.proof, tenancyId: item.tenancyId || '',
        monthAssumed: !item.month && !payment.monthAssigned && (kind === 'liability' || splitMonths.length !== 1)
      });
    }
  }

  // Historical rows are restated by declared tax month using payments known at the report cutoff.
  let balance = opening ? paise(opening.amount) * (opening.direction === 'credit' ? -1 : 1) : 0;
  const months = [];
  for (let taxMonth = firstMonth; taxMonth <= throughMonth;) {
    const rows = bucket(taxMonth);
    const rentGst = sum(rows.charges, 'amount');
    const adjustments = sum(rows.adjustments, 'amount');
    const lateFee = sum(rows.payments.filter(row => row.kind === 'late_fee'), 'amount');
    const interest = sum(rows.payments.filter(row => row.kind === 'interest'), 'amount');
    const paid = sum(rows.payments, 'amount');
    const principalPaid = sum(rows.payments.filter(row => row.kind === 'liability'), 'amount');
    const movement = rentGst + adjustments + lateFee + interest - paid;
    const openingBalance = balance;
    balance += movement;
    if (taxMonth >= from.slice(0, 7)) {
      months.push({
        month: taxMonth, opening: openingBalance / 100, rentGst: rentGst / 100, adjustment: adjustments / 100,
        lateFee: lateFee / 100, interest: interest / 100, paid: paid / 100, principalPaid: principalPaid / 100, feesPaid: (lateFee + interest) / 100, movement: movement / 100,
        closing: balance / 100, ...rows
      });
    }
    const next = new Date(taxMonth + '-01T00:00:00Z');
    next.setUTCMonth(next.getUTCMonth() + 1);
    taxMonth = next.toISOString().slice(0, 7);
  }

  return { firstMonth, opening, months, closing: balance / 100, review };
}

module.exports = { build, firstMonth };
