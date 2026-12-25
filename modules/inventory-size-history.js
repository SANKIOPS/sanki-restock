'use strict';

const fs = require('node:fs');
const path = require('node:path');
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
  const byVariant = new Map(), byUnlinkedSku = new Map();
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
    for (const line of order.lineItems || []) {
      const id = variantKey(line.variantId), sku = skuKey(line.sku);
      const qty = Math.max(0, (pieces(line.qty) || 0) - (refunds.get(String(line.id || '')) || 0));
      const map = id ? byVariant : byUnlinkedSku, key = id || sku;
      if (key && qty) map.set(key, (map.get(key) || 0) + qty);
    }
  }
  return { byVariant, byUnlinkedSku, asOf: new Date(asOf).toISOString(),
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

function stockHistory(item, receipts, sales, unique) {
  const sku = skuKey(item.sku), id = variantKey(item.variantId), unambiguousSku = unique.has(sku);
  const receipt = unambiguousSku ? receipts.get(sku) : null;
  const linkedSales = id ? sales?.byVariant.get(id) : undefined;
  const unlinkedSales = sales?.byUnlinkedSku.get(sku);
  // An old order without a variant ID can be matched by SKU only if it is unique.
  const recordedSoldQty = sales && (id || unambiguousSku) && (!unlinkedSales || unambiguousSku)
    ? (linkedSales || 0) + (unlinkedSales || 0) : null;
  return { recordedReceivedQty: receipt ?? null, recordedSoldQty };
}

module.exports = { readReceipts, readSales, recordedReceipts, recordedSales, uniqueSkus, stockHistory };
