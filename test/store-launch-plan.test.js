'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');

const launch = require('../modules/store-launch-plan');
const catalogue = require('../public/inventory-data.json');

test('Stockly launch remains an inactive, write-disabled draft', () => {
  const plan = launch.safePlan();
  assert.equal(plan.status, 'inactive_draft');
  assert.equal(plan.active, false);
  assert.equal(plan.currentOperationMode, 'SANKI only — unchanged');
  for (const key of ['shopifyWritesEnabled', 'inventoryMovesEnabled', 'posChangesEnabled', 'receiptChangesEnabled', 'replenishmentChangesEnabled']) {
    assert.equal(plan.safeguards[key], false, key);
  }
  assert.equal(plan.safeguards.explicitOwnerActivationRequired, true);
});

test('every current product is assigned to exactly SANKI or Stockly', () => {
  const audit = launch.audit(catalogue);
  assert.equal(audit.products, 353);
  assert.equal(audit.exceptionCount, 0);
  assert.deepEqual(audit.destinations.map(row => [row.name, row.collection, row.products]), [
    ['SANKI', 'SANKI Casuals', 71],
    ['Stockly', 'SANKI Funky', 282]
  ]);
});

test('inventory shows owner-only inactive launch preview without activation action', () => {
  const html = fs.readFileSync(require.resolve('../public/inventory.html'), 'utf8');
  const js = fs.readFileSync(require.resolve('../public/inventory-enhancements.js'), 'utf8');
  assert.match(html, /id="storeLaunchPlan"/);
  assert.match(js, /Inactive draft/);
  assert.match(js, /Current operations unchanged/);
  assert.match(js, /zero-stock records/);
  assert.match(js, /No activation controls are connected/);
  assert.doesNotMatch(js, /activateStockly|activate-launch|\/activate/);
});
