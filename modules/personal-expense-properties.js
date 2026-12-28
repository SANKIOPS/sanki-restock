'use strict';

const { createHash } = require('node:crypto');
const hotel = require('./sewak-park-reporting');

const C3 = 'C3_HOUSE';
const choices = [{ id: C3, name: 'C3 House' }];
const c3 = /(?<![\p{L}\p{N}])c[\s-]*3(?![\p{L}\p{N}])/iu;
const location = /(?<![\p{L}\p{N}])(?:c[\s-]*3\s+(?:house|home|residence|residential|expenses?)\b|(?:house|home|residence|at|for)\s+c[\s-]*3(?![\p{L}\p{N}]))/iu;
const otherSiteOrMixed = /\b(?:a[\s-]*3|sanki|vardhan|samast|hotel|store|office|warehouse|shop|kirti nagar|both|mixed|split|shared)\b/iu;
const houseWork = /\b(?:home|house|household|residence|residential|renovation|plumb\w*|carpent\w*|mason\w*|paint\w*|fitting\w*|repair\w*|maintenance|electrician|electrical|civil work|pest control|interiors?)\b/iu;
const houseAddress = /(?<![\p{L}\p{N}])c[\s-]*3\s*\/\s*\d{2,5}\b/iu;
const namedHouseWork = /\b(?:plumb\w*|tank|door|window|toilet|lift|sewer|fittings?|electrician|flowers?|curtains?|cleaner)\b/iu;
const clearlyOtherWork = /\b(?:vehicle|car repairs?|tyres?|tire|number plate|mobile phone|scooter|motorcycle)\b/iu;
const legacyCategory = /^c[\s-]*3\s+expenses?$/iu;
const personal = nature => String(nature || '').trim().toUpperCase() === 'PERSONAL';

function request(body, nature, hotelOperating = false) {
  if (!Object.hasOwn(body, 'propertyId')) return { present: false };
  const value = body.propertyId;
  if (value === '') return { present: true, value };
  if (!choices.some(choice => choice.id === value)) return { error: 'Choose a valid property.' };
  if (!personal(nature) || hotelOperating) return { error: 'C3 House is available for Personal household expenses.' };
  return { present: true, value };
}

function applies(record) {
  return !!record && personal(record.nature) && personal(record.reportingNature || record.nature) &&
    !hotel.isHotelExpense(record) && !record.accountingExcluded && !record.voided && !record.voidedAt &&
    !record.nonExpenseReimbursement && !record.salaryAdvanceId && !record.balanceSheetOnly && !record.rentalFeeId &&
    !['rejected', 'deleted', 'voided'].includes(record.status);
}

function label(record) {
  return applies(record) ? choices.find(choice => choice.id === record.propertyId)?.name || '' : '';
}

function apply(record, patch) {
  if (!applies(record) || patch.present && !patch.value) delete record.propertyId;
  else if (patch.present) record.propertyId = patch.value;
}

function historicalCandidates(store, canRead) {
  const records = [...Object.values(store.expenses || {}), ...Object.values(store.reconciliationExpenses || {})];
  const candidates = [];
  for (const record of records) {
    if (!applies(record) || !record.id || !canRead(record)) continue;
    const category = String(record.ledger || record.category || '');
    const evidence = [
      ['Particulars', record.particulars || record.description],
      ['Bill note', record.billNote],
      ['Saved note', record.note || record.remark || record.reconciliationSource?.remark],
      ['Original description', record.telegramNarration],
      ['Bank narration', record.reconciliationSource?.bankDescription || record.narration]
    ].map(([field, value]) => [field, String(value || '').trim()]).filter(([, value]) => value);
    const direct = evidence.find(([field, value]) => location.test(value) ||
      field!=='Bank narration' && !/\b(?:upi|imps|neft|rtgs)\s*\//iu.test(value) &&
      (houseAddress.test(value) || c3.test(value) && namedHouseWork.test(value)));
    const marker = evidence.find(([, value]) => c3.test(value));
    const mixed = evidence.some(([field, value]) => field !== 'Bank narration' && otherSiteOrMixed.test(value)) || otherSiteOrMixed.test(category);
    const saved = label(record);
    const strong = !mixed && (!!direct || legacyCategory.test(category));
    const otherWork = clearlyOtherWork.test(category) || evidence.some(([field, value]) => field!=='Bank narration'&&clearlyOtherWork.test(value));
    const weak = marker || !otherWork && (houseWork.test(category) || evidence.some(([field, value]) => field !== 'Bank narration' && houseWork.test(value)));
    if (!saved && !strong && !weak && !legacyCategory.test(category)) continue;
    const [field, detail] = direct || marker || ['Category', category];
    const reason = saved ? 'C3 House already assigned' : mixed ? 'The record may include another location or shared work' :
      direct ? field + ' identifies C3' : legacyCategory.test(category) ? 'Saved under the original C3 Expenses category' :
      marker ? 'C3 appears without a clear property description' : 'The work could be for a house, but the location is unverified';
    const version = createHash('sha256').update(JSON.stringify([record.id, record.nature, record.reportingNature, record.date, record.amount, category, evidence, saved, record.status])).digest('hex');
    candidates.push({ record, row: {
      id: record.id, date: record.date || '', vendor: record.vendor || '', particulars: evidence[0]?.[1] || '',
      category, amount: Number(record.amount || 0), status: record.status || '',
      evidence: field === 'Category' && legacyCategory.test(category) ? category : detail, reason, version,
      result: saved ? 'tagged' : strong ? 'verified' : 'review'
    } });
  }
  return candidates.sort((a, b) => b.row.date.localeCompare(a.row.date) || a.row.id.localeCompare(b.row.id));
}

module.exports = { C3, choices, request, applies, apply, label, historicalCandidates };
