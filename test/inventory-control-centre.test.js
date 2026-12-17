'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const read=name=>fs.readFileSync(path.join(__dirname,'..','public',name),'utf8');
test('inventory is presented as one searchable control centre',()=>{
  const html=read('inventory.html'),js=read('inventory-enhancements.js');
  assert.match(html,/Inventory Control Centre/);
  assert.match(html,/Search product, SKU, colour, size, rack, quantity, price or cost/);
  assert.match(html,/id="filteredSummary"/);
  for(const label of ['Stock status','Collection','Gender','Category','Product type','Colour','Size','Location','Cost status'])assert.match(js,new RegExp(label));
  assert.match(js,/Potential sales/);
  assert.match(js,/Margin on costed SKUs/);
  assert.match(js,/Low stock/);
});
