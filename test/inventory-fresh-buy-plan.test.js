'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { apiAllowedForUser } = require('../auth');
const { freshSalesEvidence } = require('../modules/inventory-size-history');
const { planInputs, buildFreshPlan } = require('../modules/fresh-buy-plan');

function item(id, handle, colour, size, collection = 'SANKI Casuals') {
  return { variantId: 'gid://shopify/ProductVariant/' + id, sku: 'SA' + id, colour, size,
    product: { handle, title: handle, tags: [
      'SANKI Collection: ' + collection, 'SANKI Category: Trousers', 'SANKI Gender: Women', 'SANKI Fit: Straight'
    ] } };
}
const items = [
  item(11, 'a', 'Black', 'M'), item(12, 'a', 'Black', 'L'), item(13, 'a', 'Black', '2XL'),
  item(21, 'b', 'Navy', 'M'), item(22, 'b', 'Navy', 'L'),
  item(31, 'c', 'Orange', 'M', 'SANKI Funky'), item(32, 'd', 'Red', 'M', 'SANKI Funky')
];
const sold = (id, qty, day = '2026-12-12') => ({ variantId: String(id), qty, day });
const evidence = {
  since: '2026-11-25', until: '2026-12-24', sampleDays: 30, lines: [
    sold(11, 19), sold(12, 10), sold(13, 4), sold(21, 12, '2026-12-13'), sold(22, 3),
    sold(31, 200), sold(32, 150, '2026-12-13')
  ]
};

test('fresh plans honor shelf space and forecast days with size, colour and design totals that add up', () => {
  const plan = buildFreshPlan({ spaces: 75, days: 15 }, evidence, { items });
  assert.equal(plan.pieces, 24);
  assert.equal(plan.spacesLeft, 51);
  assert.equal(plan.designs.length, 2);
  assert.equal(plan.designs.reduce((n, design) => n + design.pieces, 0), 24);
  for (const design of plan.designs) {
    assert.equal(design.category, 'Trousers');
    assert.equal(design.audience, 'Women');
    assert.equal(design.fit, 'Straight');
    assert.ok(design.pieces <= 12);
    assert.equal(design.colours.reduce((n, option) => n + option.pieces, 0), design.pieces);
    for (const option of design.colours) {
      assert.ok(['Black', 'Navy'].includes(option.colour));
      assert.equal(option.sizes.reduce((n, size) => n + size.pieces, 0), option.pieces);
      assert.ok(option.sizes.every(size => ['M', 'L', 'XXL'].includes(size.label)));
    }
  }
  const limited = buildFreshPlan({ spaces: 7, days: 15 }, evidence, { items });
  assert.equal(limited.pieces, 7);
  assert.equal(limited.spacesLeft, 0);
  assert.equal(buildFreshPlan({ spaces: 75, days: 5 }, evidence, { items }).pieces, 8);
  assert.deepEqual(buildFreshPlan({ spaces: 75, days: 15 }, evidence, {
    items: items.map(item => ({ ...item, availableQty: 0, levels: [{ available: 9999 }] }))
  }), plan);
});

test('fresh sizing uses separate fit and size systems, and avoids extrapolating a single design', () => {
  const singleFit = item(99, 'g', 'White', 'S');
  singleFit.product.tags[3] = 'SANKI Fit: Slim';
  const more = [...items, item(41, 'e', 'Black', '30'), item(42, 'f', 'Black', '32'), singleFit];
  const history = { ...evidence, lines: [...evidence.lines, sold(41, 12), sold(42, 10, '2026-12-14'), sold(99, 100)] };
  const plan = buildFreshPlan({ spaces: 75, days: 15 }, history, { items: more });
  assert.equal(plan.pieces, 35);
  assert.ok(plan.designs.some(design => design.colours.some(option => option.sizes.some(size => size.label === '30'))));
  for (const design of plan.designs) {
    const sizes = design.colours.flatMap(option => option.sizes.map(size => size.label));
    assert.ok(sizes.every(size => /^\d+$/.test(size)) || sizes.every(size => !/^\d+$/.test(size)));
  }
  const thin = buildFreshPlan({ spaces: 75, days: 15 }, { ...evidence, sampleDays: 7 }, { items });
  assert.equal(thin.designs.length, 0);
  assert.match(thin.reason, /complete days/);
});

test('dated evidence counts fulfilled or paid sales net of item refunds and ignores cancelled, free and current-day lines', () => {
  const line = { id: 'one', variantId: '11', qty: 5, price: 1000 };
  const paid = { financialStatus: 'paid', sourceName: 'pos', createdAt: '2026-12-15T10:00:00Z', lineItems: [line] };
  const actual = freshSalesEvidence({ sync: { lastSyncedAt: '2026-12-25T10:00:00Z', oldestAt: '2026-08-01T10:00:00Z' },
    orders: {
      one: { ...paid, refunds: [{ lineItems: [{ lineItemId: 'one', qty: 2 }] }] },
      two: { ...paid, cancelledAt: '2026-12-16' },
      three: { ...paid, financialStatus: 'pending' },
      four: { ...paid, createdAt: '2026-12-24T22:00:00Z' },
      five: { ...paid, sourceName: 'web', lineItems: [{ ...line, discount: 5000 }] },
      six: { ...paid, lineItems: [{ title: 'sa21', qty: 1, price: 500 }] }
    } });
  assert.equal(actual.sampleDays, 90);
  assert.deepEqual(actual.lines, [
    { day: '2026-12-15', variantId: '11', sku: '', qty: 3 },
    { day: '2026-12-15', variantId: '', sku: 'SA21', qty: 1 }
  ]);
});

test('access and input validation keep fresh buying private and bounded', () => {
  const path = '/api/owner/fresh-buy-plan';
  assert.equal(apiAllowedForUser({ roles: ['owner'] }, path), true);
  for (const role of ['inventory', 'admin', 'stocksearch', 'procurement', 'sales']) {
    assert.equal(apiAllowedForUser({ roles: [role] }, path), false);
  }
  assert.deepEqual(planInputs({ spaces: '75', days: '15' }), { spaces: 75, days: 15 });
  assert.equal(planInputs({ spaces: '7.5', days: '15' }), null);
  assert.equal(planInputs({ spaces: '75', days: '91' }), null);
  assert.equal(planInputs({ spaces: '0', days: '15' }), null);
});
