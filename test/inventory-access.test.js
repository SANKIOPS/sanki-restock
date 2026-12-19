'use strict';
const test = require('node:test'), assert = require('node:assert/strict');
const fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const source = file => fs.readFileSync(path.join(__dirname, '../public', file), 'utf8');
async function accessFor(user, ok = true) {
  const window = {};
  vm.runInNewContext(source('inventory-access.js'), {
    window,
    fetch: async () => ({ok,json:async()=>user})
  });
  const access = await window.sankiInventoryAccess;
  return access;
}
test('Stylist and sales inventory access excludes cleaning, movements and private costs', async () => {
  for (const role of ['stocksearch','sales']) {
    const access = await accessFor({success:true,roles:[role],allowedPages:['/inventory.html']});
    assert.deepEqual(JSON.parse(JSON.stringify(access)),{owner:false,care:false,movements:false,costs:false,categorization:false});
  }
});
test('Inventory access keeps cleaning private to authorised pages and retains private costs', async () => {
  const inventory = await accessFor({success:true,roles:['inventory'],allowedPages:['/inventory.html','/inventory-care.html']});
  assert.equal(inventory.care,true);
  assert.equal(inventory.costs,true);
  const removed = await accessFor({success:true,roles:['inventory'],allowedPages:['/inventory.html']});
  assert.equal(removed.care,false);
  const admin = await accessFor({success:true,roles:['admin'],allowedPages:'*'});
  assert.deepEqual(JSON.parse(JSON.stringify(admin)),{owner:false,care:true,movements:true,costs:true,categorization:true});
});
test('Failed permission lookup stays closed and operational tools are not loaded on inventory', async () => {
  const failed = await accessFor({},false);
  assert.deepEqual(JSON.parse(JSON.stringify(failed)),{owner:false,care:false,movements:false,costs:false,categorization:false});
  const html=source('inventory.html');
  assert.doesNotMatch(html,/inventory-movements\.js|inventory-shopify\.js|stock-movements|Shopify categorization/);
});
