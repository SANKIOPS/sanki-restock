'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { moveTrousersToMen } = require('../modules/inventory-trouser-audience');
const { resolveMetadata } = require('../modules/inventory-metadata');
const { catalog } = require('../modules/inventory-state');
const { recordedReceipts, recordedSales, stockHistory, uniqueSkus } = require('../modules/inventory-size-history');
const { apiAllowedForUser } = require('../auth');

const category = 'SANKI Category: Trousers', line = 'SANKI Collection: SANKI Casuals';
const WOMEN = 'SANKI Gender: Women', MEN = 'SANKI Gender: Men';
const ownerTag = 'SANKI Trouser Audience: Men';
const id = n => 'gid://shopify/Product/' + n;
const manual = n => ({ id: 'gid://shopify/Collection/' + n, ruleSet: null });
const smart = (n, gender) => ({ ...manual(n), ruleSet: {
  appliedDisjunctively: false, rules: [category, line, gender].map(condition => ({ column: 'TAG', relation: 'EQUALS', condition }))
} });
const collections = { women: manual(1), men: manual(2), womenTrousers: smart(3, WOMEN), menTrousers: smart(4, MEN) };

function shopifyMock(products, { badId, pending = false } = {}) {
  const stored = new Map(products.map(product => [product.id, product]));
  const writes = [];
  async function query(text, variables) {
    if (text.includes('TrouserAudienceCollections')) return collections;
    if (text.includes('TrouserAudienceProducts')) return { nodes: variables.ids.map(id => stored.get(id) || null) };
    const update = variables.product;
    writes.push(update);
    if (update.id === badId) return { productUpdate: { userErrors: [{ message: 'Test rejection' }] } };
    const before = stored.get(update.id);
    const saved = { ...before, tags: update.tags, gender: update.metafields[0],
      women: update.collectionsToLeave ? false : before.women,
      men: update.collectionsToJoin ? true : before.men,
      womenTrousers: pending, menTrousers: !pending };
    stored.set(saved.id, saved);
    return { productUpdate: { product: saved, userErrors: [] } };
  }
  return { query, writes };
}

test('the move endpoint is owner-only and rejects out-of-scope product selections before any write', async () => {
  const endpoint = '/api/owner/inventory-trousers/move-to-men';
  assert.equal(apiAllowedForUser({ username: 'admin', roles: ['admin'] }, endpoint, 'POST'), false);
  assert.equal(apiAllowedForUser({ username: 'inventory', roles: ['inventory'] }, endpoint, 'POST'), false);
  assert.equal(apiAllowedForUser({ username: 'owner', roles: ['owner'] }, endpoint, 'POST'), true);
  const shop = shopifyMock([{ id: id(1), tags: [category, line, WOMEN] }, { id: id(2), tags: ['SANKI Category: Shirts', line, WOMEN] }]);
  await assert.rejects(moveTrousersToMen(shop.query, [id(1), id(2)]), { status: 409 });
  assert.equal(shop.writes.length, 0);
});

test('a shared design moves once, saves its explicit audience, preserves other tags, and can safely retry', async () => {
  const shop = shopifyMock([{ id: id(1), handle: 'trouser', title: 'Trousers', women: true, men: false,
    tags: [category, line, WOMEN, MEN, 'SANKI Gender: Unisex', 'Black'] }]);
  const result = await moveTrousersToMen(shop.query, [id(1), id(1)]);
  assert.deepEqual(result.moved.map(product => product.handle), ['trouser']);
  assert.equal(result.storefrontPending, 0);
  const [write] = shop.writes;
  assert.deepEqual(write.tags, [category, line, 'Black', MEN, ownerTag]);
  assert.deepEqual(write.collectionsToJoin, [collections.men.id]);
  assert.deepEqual(write.collectionsToLeave, [collections.women.id]);
  assert.deepEqual(Object.keys(write).sort(), ['collectionsToJoin','collectionsToLeave','id','metafields','tags'].sort());
  const metadata = resolveMetadata({ tags: write.tags }, { gender: 'Women' }, [{ gender: 'Women' }]);
  assert.equal(metadata.gender, 'Men');
  assert.ok(!metadata.classificationIssues.some(issue => /gender/.test(issue)));
  await moveTrousersToMen(shop.query, [id(1)]);
  assert.equal(shop.writes.length, 1);
});

test('bulk move reports rejected products and pending storefront propagation separately', async () => {
  const shop = shopifyMock([1, 2].map(n => ({ id: id(n), title: 'Trouser ' + n, women: true, men: true, tags: [category, line, WOMEN] })), { badId: id(2), pending: true });
  const result = await moveTrousersToMen(shop.query, [id(1), id(2)]);
  assert.deepEqual(result.moved.map(product => product.id), [id(1)]);
  assert.deepEqual(result.failed.map(product => [product.id, product.error]), [[id(2), 'Test rejection']]);
  assert.equal(result.storefrontPending, 1);
  assert.equal(shop.writes[0].collectionsToJoin, undefined);
});

test('older Women labels can be reconciled when the item is already on the Shopify Men pages', async () => {
  const product = { id: id(1), handle: 'old-trouser', title: 'Old trouser', men: true, women: false, tags: [category, line, MEN] };
  const snapshot = { at: '2026-12-25T08:00:00Z', mapping: {},
    items: [{ id: 'item-1', sku: 'A1', product, levels: [] }] };
  const physical = [{ handle: 'old-trouser', category: 'Trousers', collection: 'SANKI Casuals', gender: 'Women' }];
  const [owner] = catalog(snapshot, physical, new Map(), { includeTrouserMoves: true });
  assert.equal(owner.trouserMoveId, product.id);
  assert.equal(owner.shopifyMenOnly, true);
  assert.equal(catalog(snapshot, physical, new Map())[0].trouserMoveId, undefined);
  const shop = shopifyMock([product]);
  const result = await moveTrousersToMen(shop.query, [product.id]);
  assert.equal(result.moved.length, 1);
  assert.equal(shop.writes[0].collectionsToJoin, undefined);
  assert.equal(shop.writes[0].collectionsToLeave, undefined);
});

test('per-size history uses confirmed receipts and net recorded sales independently of available stock', () => {
  const receipts = recordedReceipts({ pos: {
    posted: { status: 'posted', lines: [{ sku: 'AA', qty: 10 }, { sku: 'BB', qty: 9, receivedQty: 0 }] },
    submitted: { status: 'received', workflow: { weightApproval: { status: 'pending' } }, lines: [{ sku: 'AA', qty: 2 }] },
    pending: { status: 'received', lines: [{ sku: 'AA', qty: 50 }] },
    cancelled: { status: 'cancelled', lines: [{ sku: 'AA', qty: 60 }] },
    shopifyHistory: { historical: true, status: 'posted', lines: [{ sku: 'CC', qty: 70 }] }
  } });
  const sales = recordedSales({ sync: { lastSyncedAt: '2026-12-25T08:00:00Z' }, orders: {
    paid: { financialStatus: 'partially_refunded', lineItems: [{ id: 'x', variantId: '11', sku: 'AA', qty: 4 }, { id: 'y', variantId: '11', sku: 'AA', qty: 3 }], refunds: [{ lineItems: [{ lineItemId: 'x', qty: 2 }] }] },
    legacy: { financialStatus: 'paid', lineItems: [{ id: 'legacy', sku: 'AA', qty: 1 }] },
    cancelled: { cancelledAt: '2026-12-23', financialStatus: 'paid', lineItems: [{ variantId: '11', qty: 30 }] },
    testOrder: { test: true, financialStatus: 'paid', lineItems: [{ variantId: '11', qty: 30 }] },
    unpaid: { financialStatus: 'pending', lineItems: [{ variantId: '11', qty: 30 }] }
  } });
  const item = { sku: 'AA', variantId: 'gid://shopify/ProductVariant/11', availableQty: 3 };
  const unique = uniqueSkus([item, { sku: 'BB', variantId: '22' }]);
  assert.deepEqual(stockHistory(item, receipts, sales, unique), { recordedReceivedQty: 12, recordedSoldQty: 6 });
  assert.deepEqual(stockHistory({ sku: 'BB', variantId: '22' }, receipts, sales, unique), { recordedReceivedQty: 0, recordedSoldQty: 0 });
  assert.deepEqual(stockHistory({ sku: 'CC' }, receipts, null, unique), { recordedReceivedQty: null, recordedSoldQty: null });
  assert.deepEqual(stockHistory(item, receipts, sales, uniqueSkus([item, { ...item, variantId: '31' }])), { recordedReceivedQty: null, recordedSoldQty: null });
});
