'use strict';

const SINCE = '2026-04-01';
const PAGE_SIZE = 1000;
const MANUAL_REASONS = ['manual_adjustment', 'csv_adjustment', 'correction'];
const REMOVAL_REASONS = [...MANUAL_REASONS, 'damaged', 'shrinkage', 'theft_or_loss', 'promotion_or_donation', 'loss'];
const reportDate = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', dateStyle: 'short' });
const apiQuery = `query InventoryAdjustmentHistory($report: String!) {
  shopifyqlQuery(query: $report) { parseErrors tableData { rows } }
}`;

function dayInStore(value) {
  const date = new Date(value || NaN);
  return Number.isFinite(date.getTime()) ? reportDate.format(date) : '';
}

function itemKey(value) {
  return String(value ?? '').match(/^(?:gid:\/\/shopify\/InventoryItem\/)?(\d+)$/)?.[1] || '';
}

function reportQuery(until, offset) {
  return `FROM inventory_adjustment_history
SHOW inventory_adjustment_change
WHERE inventory_state = 'available' AND inventory_change_reason IN (${REMOVAL_REASONS.map(reason => "'"+reason+"'").join(', ')})
GROUP BY day, inventory_item_id, inventory_change_reason
SINCE ${SINCE} UNTIL ${until}
ORDER BY day ASC, inventory_item_id ASC, inventory_change_reason ASC
LIMIT ${PAGE_SIZE}
OFFSET ${offset}`;
}

function summarize(rows) {
  const byItem = Object.create(null);
  for (const row of rows) {
    const id = itemKey(row.inventory_item_id), day = row.day;
    const qty = row.inventory_adjustment_change == null || row.inventory_adjustment_change === ''
      ? NaN : Number(row.inventory_adjustment_change);
    if (!id || !/^\d{4}-\d{2}-\d{2}$/.test(day) || !Number.isSafeInteger(qty)) {
      throw new Error('Invalid row in the Shopify inventory adjustment report.');
    }
    const reason = String(row.inventory_change_reason).toLowerCase().replaceAll(' ', '_');
    if (!REMOVAL_REASONS.includes(reason)) throw new Error('Unexpected reason in the Shopify inventory adjustment report.');
    const days = byItem[id] ||= {};
    const counts = days[day] ||= { change: 0, manual: 0 };
    counts.change += qty;
    if (MANUAL_REASONS.includes(reason)) counts.manual += qty;
  }
  for (const [id, days] of Object.entries(byItem)) {
    byItem[id] = Object.entries(days).sort(([a], [b]) => a.localeCompare(b)).flatMap(([day, counts]) => {
      const removed = Math.max(0, -counts.change);
      return removed ? [{ day, removed, manual: Math.min(removed, Math.max(0, -counts.manual)) }] : [];
    });
  }
  return byItem;
}

async function fetchAdjustmentHistory(query, now = new Date()) {
  const until = dayInStore(now), rows = [];
  for (let offset = 0; offset <= 25000; offset += PAGE_SIZE) {
    const { shopifyqlQuery: result } = await query(apiQuery, { report: reportQuery(until, offset) });
    if (!result || result.parseErrors?.length || !Array.isArray(result.tableData?.rows)) {
      throw new Error('Shopify did not return the inventory adjustment report. ' + (result?.parseErrors?.join(' ') || ''));
    }
    const page = result.tableData.rows;
    rows.push(...page);
    if (page.length < PAGE_SIZE) return { at: now.toISOString(), since: SINCE, until, byItem: summarize(rows) };
  }
  throw new Error('Shopify inventory adjustment report exceeded its page limit.');
}

function validAdjustmentHistory(saved) {
  return Number.isFinite(Date.parse(saved?.at)) && saved.since === SINCE &&
    /^\d{4}-\d{2}-\d{2}$/.test(saved.until) && saved.byItem && typeof saved.byItem === 'object' &&
    !Array.isArray(saved.byItem);
}

module.exports = { dayInStore, itemKey, summarize, fetchAdjustmentHistory, validAdjustmentHistory };
