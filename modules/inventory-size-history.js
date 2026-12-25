'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { dayInStore, itemKey } = require('./inventory-adjustment-history');
const dataDir = process.env.DATA_PATH ? path.dirname(process.env.DATA_PATH) : path.join(__dirname, '..');
const orderFile = process.env.ORDERS_PATH || path.join(dataDir, 'orders.json');
const purchaseFile = process.env.PROCUREMENT_PATH || path.join(dataDir, 'procurement.json');

const skuKey = value => String(value || '').trim().toUpperCase();
const variantKey = value => String(value || '').trim().match(/^(?:gid:\/\/shopify\/ProductVariant\/)?(\d+)$/)?.[1] || '';
const pieces = value => value != null && String(value).trim() && Number.isSafeInteger(Number(value)) && Number(value) >= 0
  ? Number(value) : null;

function recordedReceipts(store) {
  const totals = new Map();
  for (const po of Object.values(store.pos || {})) {
    if (!po || po.historical) continue;
    const confirmed = po.status === 'posted' || po.status === 'posting_partial' ||
      (po.status === 'received' && ['pending', 'approved'].includes(po.workflow?.weightApproval?.status));
    if (!confirmed) continue;
    for (const line of po.lines || []) {
      const sku = skuKey(line.sku), qty = pieces(line.receivedQty ?? line.qty);
      if (sku && qty !== null) totals.set(sku, (totals.get(sku) || 0) + qty);
    }
  }
  return totals;
}

function recordedSales(store) {
  const byVariant = new Map(), byUnlinkedSku = new Map(), customPosBySku = new Map();
  const asOf = Date.parse(store.sync?.lastSyncedAt || '');
  const count = Object.keys(store.orders || {}).length;
  if (!Number.isFinite(asOf)) return null;
  const oldest = Date.parse(store.sync?.oldestAt || '');
  for (const order of Object.values(store.orders || {})) {
    if (!order || order.cancelledAt || order.test || ['voided', 'refunded'].includes(order.financialStatus)) continue;
    const paid = ['paid', 'partially_refunded'].includes(order.financialStatus);
    if (!paid && order.deliveryComplete !== true) continue;
    const refunds = new Map();
    for (const refund of order.refunds || []) {
      for (const line of refund.lineItems || []) {
        const id = String(line.lineItemId || '');
        if (id) refunds.set(id, (refunds.get(id) || 0) + (pieces(line.qty) || 0));
      }
    }
    const pos = String(order.sourceName || order.channel || '').toLowerCase() === 'pos';
    const day = pos ? dayInStore(order.processedAt || order.createdAt) : '';
    for (const line of order.lineItems || []) {
      const id = variantKey(line.variantId), sku = skuKey(line.sku);
      const qty = Math.max(0, (pieces(line.qty) || 0) - (refunds.get(String(line.id || '')) || 0));
      const map = id ? byVariant : byUnlinkedSku, key = id || sku;
      if (key && qty) map.set(key, (map.get(key) || 0) + qty);
      if (pos && qty && !id && !sku && !line.productId) {
        const title = skuKey(line.title);
        if (!title) continue;
        if (!customPosBySku.has(title)) customPosBySku.set(title, []);
        customPosBySku.get(title).push({ day, qty });
      }
    }
  }
  return { byVariant, byUnlinkedSku, customPosBySku, asOf: new Date(asOf).toISOString(),
    oldestOrderAt: count && Number.isFinite(oldest) ? new Date(oldest).toISOString() : null };
}

function fileSummary(file, summarize, fallback) {
  let key, value = fallback;
  return () => {
    try {
      const stats = fs.statSync(file);
      const current = [stats.ino, stats.mtimeMs, stats.size].join(':');
      if (current !== key) {
        value = summarize(JSON.parse(fs.readFileSync(file, 'utf8')));
        key = current;
      }
      return value;
    } catch (_) {
      return fallback;
    }
  };
}

const readReceipts = fileSummary(purchaseFile, recordedReceipts, new Map());
const readSales = fileSummary(orderFile, recordedSales, null);

function uniqueSkus(items) {
  const counts = new Map();
  for (const item of items) {
    const sku = skuKey(item.sku);
    if (sku) counts.set(sku, (counts.get(sku) || 0) + 1);
  }
  return new Set([...counts].filter(([, count]) => count === 1).map(([sku]) => sku));
}

function overlappingPosQty(custom, days, excess, since) {
  if (excess <= 0 || !custom.length) return 0;
  const sales = custom.filter(sale => sale.day >= since).sort((a, b) => a.day.localeCompare(b.day));
  let matched = 0, pending = 0, index = 0;
  for (const day of days) {
    while (index < sales.length && sales[index].day <= day.day) pending += sales[index++].qty;
    const qty = Math.min(pending, day.manual, excess - matched);
    matched += qty;
    pending -= qty;
    if (matched === excess) break;
  }
  return matched;
}

function stockHistory(item, receipts, sales, unique, adjustments, ownedQty) {
  const sku = skuKey(item.sku), id = variantKey(item.variantId), unambiguousSku = unique.has(sku);
  const receipt = unambiguousSku ? receipts.get(sku) : null;
  const linkedSales = id ? sales?.byVariant.get(id) : undefined;
  const unlinkedSales = sales?.byUnlinkedSku.get(sku);
  // An old order without a variant ID can be matched by SKU only if it is unique.
  const custom = unambiguousSku ? sales?.customPosBySku?.get(sku) || [] : [];
  const recordedSoldQty = sales && (id || unambiguousSku) && (!unlinkedSales || unambiguousSku)
    ? (linkedSales || 0) + (unlinkedSales || 0) + custom.reduce((sum, line) => sum + line.qty, 0) : null;
  const history = { recordedReceivedQty: receipt ?? null, recordedSoldQty };
  const inventoryId = itemKey(item.id);
  if (!adjustments || !inventoryId || item.tracked === false) return history;
  const days = adjustments.byItem[inventoryId] || [];
  const removed = days.reduce((sum, day) => sum + day.removed, 0);
  const canReconcile = Number.isFinite(receipt) && Number.isFinite(recordedSoldQty) && Number.isFinite(ownedQty);
  // A custom POS line does not deduct Shopify stock. A later manual removal
  // can reflect that sale. Match it only to the extent both counts overlap
  // the recorded receipts and on-hand balance.
  const excess = canReconcile ? recordedSoldQty + ownedQty + removed - receipt : 0;
  const overlap = overlappingPosQty(custom, days, excess, adjustments.since);
  history.recordedAdjustedOutQty = removed - overlap;
  if (canReconcile) {
    history.unexplainedQty = Math.max(0, receipt - recordedSoldQty - ownedQty - history.recordedAdjustedOutQty);
  }
  return history;
}

module.exports = { readReceipts, readSales, recordedReceipts, recordedSales, uniqueSkus, stockHistory };
