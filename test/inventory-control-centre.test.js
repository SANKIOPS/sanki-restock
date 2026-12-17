'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const read=name=>fs.readFileSync(path.join(__dirname,'..','public',name),'utf8');
test('inventory is presented as one searchable control centre',()=>{
  const html=read('inventory.html'),js=read('inventory-enhancements.js'),css=read('inventory-control-centre.css');
  assert.match(html,/<h1>Inventory<\/h1>/);
  assert.match(html,/Product, SKU, colour, size, rack, quantity or amount/);
  assert.match(html,/id="filteredSummary"/);
  assert.doesNotMatch(html,/Move stock|Shopify categorization|Live Shopify quantities|inventory-movements\.js|inventory-shopify\.js/);
  assert.match(css,/\.cards\{display:flex;[^}]*flex-wrap:nowrap/);
  assert.match(css,/\.stock-source\{display:none\}/);
  assert.match(js,/\['cleaning','Dry cleaning'/);
  assert.match(js,/\['miscellaneous','Not for sale'/);
  for(const label of ['Stock status','Collection','Gender','Category','Product type','Colour','Size','Location','Cost status'])assert.match(js,new RegExp(label));
  assert.match(js,/Potential sales/);
  assert.match(js,/Margin on costed SKUs/);
  assert.match(js,/Low stock/);
});
