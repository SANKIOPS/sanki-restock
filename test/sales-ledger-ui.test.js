const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const root=path.join(__dirname,'..');

test('sales evidence is embedded in Orders while old Ledgers links redirect',()=>{
  const html=fs.readFileSync(path.join(root,'public','expenses.html'),'utf8');
  const js=fs.readFileSync(path.join(root,'public','sales-ledger.js'),'utf8');
  assert.doesNotMatch(html,/data-t="salesledger">Sales ledger/);
  assert.match(html,/location\.replace\('\/sales-orders\.html/);
  assert.match(js,/renderData/);
  for(const label of ['Overview','Daily Sales','Settlements','Pending & Concerns'])assert.match(js,new RegExp(label.replace('&','&')));
  assert.match(js,/\/api\/orders-ledger\/integrated/);
  assert.match(js,/data-sl-open/);
  assert.match(js,/Finalized ledger evidence/);
  assert.doesNotMatch(js,/showModal|<dialog/);
});
